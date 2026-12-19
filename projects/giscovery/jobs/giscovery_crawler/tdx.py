"""TDX 運輸資料流通服務（https://tdx.transportdata.tw）GIS 圖資的共用爬蟲。

crawlers/<task_name>.py 直接 re-export 本模組的 main()，各 task 的差異都寫在 crawler-config.jsonl：

    download_url    API 網址；有 {key} 時會依 tdx_keys 逐一代入（例如各營運業者、各縣市），結果合併成一個檔
    tdx_keys        {key} 要代入的值清單
    tdx_key_field   把代入的 key 寫進每個 feature 屬性的欄位名（選填，例如 OperatorCode、CityCode）
    secret_scope    TDX 金鑰所在的 secret scope（預設 gis-scope，key 為 tdx-client-id / tdx-client-secret）
    file_format     固定 geojson

流程：取 token（Client Credentials）→ 依序呼叫每個 key（固定加 $format=GEOJSON）→ 檢查每個回應都是
FeatureCollection → 把 TDX 包在 properties.model 的屬性攤平 → 全部成功才合併寫成 <task_name>.geojson。
任何一個呼叫最終失敗都會拋錯、不寫檔，Volume 上既有的檔案維持不動（下游 etl / geo task 也不會執行）。

用量限制（基礎會員，見 https://tdx.transportdata.tw/pricing）：每把金鑰每分鐘 5 次，超過回 HTTP 429；
每月 3 點（基礎服務 1,500 次或 150 MB 扣 1 點，兩者合併計算），用到 105% 會停權到月底。所以：
- 每次呼叫（含取 token）至少間隔 MIN_INTERVAL_SECONDS 秒；同一把金鑰的各 job 排程也要錯開
- 429、5xx、逾時、連線錯誤會等待後重試，用完次數仍失敗就拋錯
- 其他非 200（401 / 403、點數用完等）不重試，直接拋錯
"""

import json
import time
from collections.abc import Callable
from dataclasses import dataclass
from typing import Any
from urllib.parse import quote

import requests

AUTH_URL = "https://tdx.transportdata.tw/auth/realms/TDXConnect/protocol/openid-connect/token"
API_PREFIX = "https://tdx.transportdata.tw/api/"
DEFAULT_SECRET_SCOPE = "gis-scope"
CLIENT_ID_KEY = "tdx-client-id"
CLIENT_SECRET_KEY = "tdx-client-secret"

# Basic members get 5 calls per minute per key; 13 s between calls keeps a small margin
MIN_INTERVAL_SECONDS = 13.0
MAX_ATTEMPTS = 4
# Waits retry_wait * attempt seconds before the next attempt (60, 120, 180 s by default)
RETRY_WAIT_SECONDS = 60.0
RETRYABLE_STATUS = frozenset({429, 500, 502, 503, 504})
TIMEOUT_SECONDS = 120


class TdxError(RuntimeError):
    """TDX 呼叫失敗或回應內容不符預期；拋出時不會寫檔。"""


def _snippet(text: str, limit: int = 200) -> str:
    return text[:limit].replace("\n", " ")


class TdxClient:
    """依序呼叫 TDX API：快取 token、控制呼叫間隔、遇到可重試的錯誤時等待後重試。"""

    def __init__(
        self,
        client_id: str,
        client_secret: str,
        *,
        session: Any = None,
        min_interval: float = MIN_INTERVAL_SECONDS,
        max_attempts: int = MAX_ATTEMPTS,
        retry_wait: float = RETRY_WAIT_SECONDS,
        timeout: float = TIMEOUT_SECONDS,
        sleep: Callable[[float], None] = time.sleep,
        clock: Callable[[], float] = time.monotonic,
    ):
        if not client_id or not client_secret:
            raise ValueError("TDX client id / secret 不可為空")
        self._client_id = client_id
        self._client_secret = client_secret
        self._session = session or requests.Session()
        self._min_interval = min_interval
        self._max_attempts = max_attempts
        self._retry_wait = retry_wait
        self._timeout = timeout
        self._sleep = sleep
        self._clock = clock
        self._last_call: float | None = None
        self._token: str | None = None
        self.data_calls = 0
        self.retries = 0
        # Decoded body size, and the size on the wire when the server sends Content-Length (gzip)
        self.bytes_decoded = 0
        self.bytes_on_wire = 0

    def _throttle(self) -> None:
        if self._last_call is not None:
            wait = self._min_interval - (self._clock() - self._last_call)
            if wait > 0:
                self._sleep(wait)
        self._last_call = self._clock()

    def _request(self, method: str, url: str, label: str, **kwargs) -> requests.Response:
        for attempt in range(1, self._max_attempts + 1):
            self._throttle()
            try:
                res = self._session.request(method, url, timeout=self._timeout, **kwargs)
            except (requests.Timeout, requests.ConnectionError) as e:
                reason = f"{type(e).__name__}: {e}"
            else:
                if res.status_code == 200:
                    return res
                if res.status_code not in RETRYABLE_STATUS:
                    raise TdxError(f"{label}: HTTP {res.status_code}，不重試（{_snippet(res.text)!r}）")
                reason = f"HTTP {res.status_code}"
            if attempt == self._max_attempts:
                raise TdxError(f"{label}: 重試 {self._max_attempts - 1} 次後仍失敗（{reason}）")
            wait = self._retry_wait * attempt
            self.retries += 1
            print(f"  [tdx] {label}: {reason}，{wait:.0f} 秒後重試（第 {attempt}/{self._max_attempts - 1} 次）")
            self._sleep(wait)
        raise AssertionError("unreachable")

    def token(self) -> str:
        """取 access token（有效 24 小時，同一個 client 只取一次）。"""
        if self._token is None:
            res = self._request(
                "POST",
                AUTH_URL,
                "取得 TDX token",
                data={
                    "grant_type": "client_credentials",
                    "client_id": self._client_id,
                    "client_secret": self._client_secret,
                },
            )
            try:
                self._token = res.json()["access_token"]
            except (ValueError, KeyError, TypeError) as e:
                raise TdxError(f"取得 TDX token: 回應沒有 access_token（{type(e).__name__}）") from None
        return self._token

    def get_json(self, url: str, label: str) -> Any:
        headers = {"authorization": f"Bearer {self.token()}", "Accept-Encoding": "gzip"}
        res = self._request("GET", url, label, headers=headers)
        self.data_calls += 1
        self.bytes_decoded += len(res.content)
        self.bytes_on_wire += int(res.headers.get("Content-Length") or len(res.content))
        try:
            return res.json()
        except ValueError:
            raise TdxError(f"{label}: 回應不是 JSON（{_snippet(res.text)!r}）") from None


@dataclass(frozen=True)
class TdxTaskConfig:
    task_name: str
    url_template: str
    keys: tuple[str, ...]
    key_field: str | None
    secret_scope: str


def parse_task_config(params: dict[str, Any]) -> TdxTaskConfig:
    task_name = params["task_name"]
    url = params.get("download_url") or ""
    if not url.startswith(API_PREFIX):
        raise ValueError(f"{task_name}: download_url 必須是 {API_PREFIX} 開頭的 TDX API，收到 {url!r}")
    if "$format" in url:
        raise ValueError(f"{task_name}: download_url 不要帶 $format，程式固定加 $format=GEOJSON")
    if params.get("file_format") != "geojson":
        raise ValueError(f"{task_name}: TDX GIS 圖資的 file_format 必須是 geojson")
    keys = params.get("tdx_keys") or []
    if not isinstance(keys, list) or not all(isinstance(k, str) and k for k in keys):
        raise ValueError(f"{task_name}: tdx_keys 必須是非空字串的清單")
    if ("{key}" in url) != bool(keys):
        raise ValueError(f"{task_name}: download_url 有 {{key}} 時才需要 tdx_keys（兩者要同時有或同時沒有）")
    if len(set(keys)) != len(keys):
        raise ValueError(f"{task_name}: tdx_keys 有重複值")
    return TdxTaskConfig(
        task_name=task_name,
        url_template=url,
        keys=tuple(keys),
        key_field=params.get("tdx_key_field") or None,
        secret_scope=params.get("secret_scope") or DEFAULT_SECRET_SCOPE,
    )


def build_url(template: str, key: str | None = None) -> str:
    url = template.replace("{key}", quote(key, safe="")) if key is not None else template
    return f"{url}{'&' if '?' in url else '?'}$format=GEOJSON"


def flatten_properties(properties: dict[str, Any] | None) -> dict[str, Any]:
    """TDX 把屬性包在 properties.model；攤平成一層，巢狀 dict 展開成 <欄位>_<子欄位>，list 轉成 JSON 字串。"""
    props = dict(properties or {})
    model = props.pop("model", None)
    if isinstance(model, dict):
        source = {**model, **props}
    else:
        source = props if model is None else {**props, "model": model}
    flat: dict[str, Any] = {}
    for key, value in source.items():
        if isinstance(value, dict):
            for sub_key, sub_value in value.items():
                flat[f"{key}_{sub_key}"] = (
                    json.dumps(sub_value, ensure_ascii=False) if isinstance(sub_value, (dict, list)) else sub_value
                )
        elif isinstance(value, list):
            flat[key] = json.dumps(value, ensure_ascii=False)
        else:
            flat[key] = value
    return flat


def features_of(data: Any, label: str) -> list[dict[str, Any]]:
    """確認回應是 GeoJSON FeatureCollection，回傳 features；錯誤訊息的 JSON 等其他內容一律拋錯。"""
    if not isinstance(data, dict) or data.get("type") != "FeatureCollection" or not isinstance(data.get("features"), list):
        raise TdxError(f"{label}: 回應不是 GeoJSON FeatureCollection（{_snippet(json.dumps(data, ensure_ascii=False))!r}）")
    return data["features"]


def collect_features(client: Any, cfg: TdxTaskConfig) -> tuple[list[dict[str, Any]], dict[str, int]]:
    """依序呼叫每個 key 並合併 features，回傳 (features, 每個 key 的筆數)。

    單一 key 沒有資料只印警告（例如某縣市沒有自行車道）；全部都沒有資料就拋錯，不寫檔。
    """
    features: list[dict[str, Any]] = []
    counts: dict[str, int] = {}
    for key in cfg.keys or (None,):
        label = f"{cfg.task_name}[{key}]" if key else cfg.task_name
        batch = features_of(client.get_json(build_url(cfg.url_template, key), label), label)
        counts[key or cfg.task_name] = len(batch)
        if not batch:
            print(f"  [tdx] warning: {label} 沒有資料")
        for feature in batch:
            props = flatten_properties(feature.get("properties"))
            if cfg.key_field and key:
                props = {cfg.key_field: key, **props}
            features.append({"type": "Feature", "geometry": feature.get("geometry"), "properties": props})
        print(f"  [tdx] {label}: {len(batch):,} feature(s)")
    if not features:
        raise TdxError(f"{cfg.task_name}: 所有呼叫都沒有資料，不寫檔")
    return features, counts


def main(sink, params, secrets, *, client: Any = None):
    cfg = parse_task_config(params)
    if client is None:
        client = TdxClient(secrets(cfg.secret_scope, CLIENT_ID_KEY), secrets(cfg.secret_scope, CLIENT_SECRET_KEY))
    features, counts = collect_features(client, cfg)
    print(
        f"* {len(features):,} feature(s) from {getattr(client, 'data_calls', '?')} call(s) "
        f"({getattr(client, 'retries', 0)} retried); received {getattr(client, 'bytes_on_wire', 0):,} bytes on the wire, "
        f"{getattr(client, 'bytes_decoded', 0):,} bytes decoded; per key: {json.dumps(counts, ensure_ascii=False)}"
    )
    content = json.dumps({"type": "FeatureCollection", "features": features}, ensure_ascii=False, separators=(",", ":"))
    return [sink.write(f"{cfg.task_name}.geojson", content)]
