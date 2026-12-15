"""地點 / 地址搜尋：後端代查 OSM Nominatim，遵守其使用政策（https://operations.osmfoundation.org/policies/nominatim/）。

- 所有請求合計每秒最多 1 次（多個請求同時進來時排隊等待）
- 帶可辨識 app 的 User-Agent
- 結果快取在記憶體（含查無結果），同一個查詢不會重查
- 只在使用者送出時查詢，前端不做邊打邊提示（政策禁止）
- 不限國家、不指定語言（結果用當地名稱）
- 台灣門牌地址連寫時 Nominatim 查不到（例如「臺北市信義區市府路1號」），先改寫成「臺北市, 信義區, 市府路 1 號」再查
"""

import json
import re
import threading
import time
import unicodedata
import urllib.error
import urllib.parse
import urllib.request
from collections import OrderedDict
from typing import Callable

NOMINATIM_URL = "https://nominatim.openstreetmap.org/search"
USER_AGENT = "giscovery-map/1.0 (personal Databricks App; low-volume interactive search)"
MAX_QUERY_LENGTH = 200


class SearchError(Exception):
    """Nominatim 無法回應（連線失敗、HTTP 錯誤、格式不對）。"""


def normalize_query(q: str) -> str:
    return " ".join(q.split())


# Taiwan street address: [postcode][臺灣]縣市 鄉鎮市區 [村里N鄰] street(incl. 段/巷/弄) N[之M]號[之M] [floor/room]
# A trailing 之M (號之1), village/neighbourhood and floor/room are dropped so the base house number can still match
_TW_ADDRESS = re.compile(
    r"^(?:\d{3,6})?(?:臺灣|台灣)?"
    r"(?P<city>\w{2}[縣市])?"
    r"(?P<district>\w{1,3}?[鄉鎮市區])?"
    r"(?:\w{1,3}?[村里]\d+鄰)?"
    r"(?P<street>\w+?(?:路|街|大道|段|巷|弄))"
    r"(?P<number>\d+(?:之\d+)?)號(?:之\d+)?"
    r"(?:.*[樓室Ff])?$"
)


def format_tw_address(q: str) -> str | None:
    """連寫的台灣門牌地址改寫成 Nominatim 查得到的「縣市, 區, 街路 號碼 號」；不像地址就回傳 None。"""
    compact = re.sub(r"[\s,，、]+", "", unicodedata.normalize("NFKC", q))
    m = _TW_ADDRESS.match(compact)
    if not m:
        return None
    parts = [m["city"], m["district"], f"{m['street']} {m['number']} 號"]
    return ", ".join(p for p in parts if p)


def _http_get(url: str, timeout: float) -> bytes:
    req = urllib.request.Request(url, headers={"User-Agent": USER_AGENT})
    with urllib.request.urlopen(req, timeout=timeout) as res:
        return res.read()


def parse_results(raw: list) -> list[dict]:
    """Nominatim jsonv2 → [{name, lon, lat, bbox: [west, south, east, north], kind}]。"""
    results = []
    for item in raw:
        south, north, west, east = (float(v) for v in item["boundingbox"])
        results.append(
            {
                "name": item["display_name"],
                "lon": float(item["lon"]),
                "lat": float(item["lat"]),
                "bbox": [west, south, east, north],
                "kind": item.get("type") or item.get("category") or "",
            }
        )
    return results


class PlaceSearch:
    def __init__(
        self,
        fetch: Callable[[str, float], bytes] = _http_get,
        *,
        limit: int = 8,
        min_interval: float = 1.0,
        timeout: float = 10.0,
        cache_size: int = 500,
        cache_seconds: float = 24 * 3600,
        clock: Callable[[], float] = time.monotonic,
        sleep: Callable[[float], None] = time.sleep,
    ):
        self.fetch = fetch
        self.limit = limit
        self.min_interval = min_interval
        self.timeout = timeout
        self.cache_size = cache_size
        self.cache_seconds = cache_seconds
        self.clock = clock
        self.sleep = sleep
        self._cache: OrderedDict[str, tuple[float, list[dict]]] = OrderedDict()
        self._cache_lock = threading.Lock()
        self._rate_lock = threading.Lock()
        self._last_call = float("-inf")
        self.api_calls = 0

    def _cached(self, key: str) -> list[dict] | None:
        with self._cache_lock:
            hit = self._cache.get(key)
            if hit is None or self.clock() - hit[0] > self.cache_seconds:
                return None
            self._cache.move_to_end(key)
            return hit[1]

    def _store(self, key: str, results: list[dict]) -> None:
        with self._cache_lock:
            self._cache[key] = (self.clock(), results)
            self._cache.move_to_end(key)
            while len(self._cache) > self.cache_size:
                self._cache.popitem(last=False)

    def search(self, q: str) -> list[dict]:
        query = normalize_query(q)
        if not query or len(query) > MAX_QUERY_LENGTH:
            raise ValueError(f"query must be 1-{MAX_QUERY_LENGTH} characters")
        query = format_tw_address(query) or query
        key = query.casefold()
        cached = self._cached(key)
        if cached is not None:
            return cached

        url = NOMINATIM_URL + "?" + urllib.parse.urlencode({"q": query, "format": "jsonv2", "limit": self.limit})
        # One request at a time, at least min_interval apart, across all users
        with self._rate_lock:
            cached = self._cached(key)  # another request may have fetched it while we waited
            if cached is not None:
                return cached
            wait = self._last_call + self.min_interval - self.clock()
            if wait > 0:
                self.sleep(wait)
            self._last_call = self.clock()
            self.api_calls += 1
            try:
                body = self.fetch(url, self.timeout)
            except urllib.error.HTTPError as e:
                raise SearchError(f"Nominatim HTTP {e.code}") from e
            except OSError as e:  # URLError, timeouts, connection errors
                raise SearchError(f"cannot reach Nominatim: {e}") from e
        try:
            results = parse_results(json.loads(body))
        except (ValueError, KeyError, TypeError) as e:
            raise SearchError(f"unexpected Nominatim response: {type(e).__name__}") from e
        self._store(key, results)
        return results
