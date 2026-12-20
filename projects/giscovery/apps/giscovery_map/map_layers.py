"""giscovery map app 的圖層目錄與 GeoParquet → GeoJSON 轉換。

- layers.json 定義類別與圖層（標題、geoready 內的檔案、顏色、是否叢集…），load_catalog 讀取並檢查。
- 圖層資料從 geoready Volume 讀 GeoParquet（EPSG:4326），轉成 GeoJSON FeatureCollection 給前端。
- LayerStore 以檔案的 last_modified 判斷是否要重讀，並快取轉好的 GeoJSON（gzip 後）。
"""

from __future__ import annotations

import gzip
import hashlib
import io
import json
import os
import re
import threading
import time
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable, Protocol

import numpy as np
import pyarrow.parquet as pq
import shapely

CONFIG_PATH = Path(__file__).with_name("layers.json")
# Columns written by geoNormalize that are not feature attributes
INTERNAL_COLUMNS = frozenset({"geometry", "bbox"})
# 6 decimal places of a degree is about 0.1 m, enough for display and roughly halves the GeoJSON size
COORD_DECIMALS = 6
_COLOR_RE = re.compile(r"^#[0-9a-fA-F]{6}$")
_ID_RE = re.compile(r"^[A-Za-z0-9_]+$")
# shapely geometry type id -> geometry family used by the frontend to pick the layer style
_FAMILY = {0: "point", 4: "point", 1: "line", 2: "line", 5: "line", 3: "polygon", 6: "polygon"}


class CatalogError(ValueError):
    """layers.json 內容不合法。"""


@dataclass(frozen=True)
class Category:
    id: str
    title: str


@dataclass(frozen=True)
class LayerSpec:
    id: str
    category: str
    title: str
    file: str
    color: str
    cluster: bool = False
    default_visible: bool = False
    hidden_fields: tuple[str, ...] = ()
    note: str | None = None
    # Below this map zoom the layer is neither drawn nor downloaded (for very large layers); None = always
    min_zoom: float | None = None

    def public(self) -> dict[str, Any]:
        """前端需要的設定（不含 Volume 內的檔案路徑）。"""
        return {
            "id": self.id,
            "category": self.category,
            "title": self.title,
            "color": self.color,
            "cluster": self.cluster,
            "default_visible": self.default_visible,
            "note": self.note,
            "min_zoom": self.min_zoom,
        }


@dataclass(frozen=True)
class Catalog:
    categories: list[Category]
    layers: list[LayerSpec]

    def layer(self, layer_id: str) -> LayerSpec | None:
        return next((layer for layer in self.layers if layer.id == layer_id), None)


def parse_catalog(data: dict[str, Any]) -> Catalog:
    """檢查並轉換 layers.json 的內容；不合法時拋 CatalogError。"""
    categories = [Category(id=c["id"], title=c["title"]) for c in data.get("categories", [])]
    category_ids = [c.id for c in categories]
    if not categories or len(set(category_ids)) != len(category_ids):
        raise CatalogError("categories must be non-empty with unique ids")

    layers = []
    for raw in data.get("layers", []):
        unknown = set(raw) - set(LayerSpec.__dataclass_fields__)
        if unknown:
            raise CatalogError(f"layer {raw.get('id')!r} has unknown keys: {sorted(unknown)}")
        layer = LayerSpec(**{**raw, "hidden_fields": tuple(raw.get("hidden_fields", ()))})
        if not _ID_RE.match(layer.id):
            raise CatalogError(f"layer id {layer.id!r} must match {_ID_RE.pattern}")
        if layer.category not in category_ids:
            raise CatalogError(f"layer {layer.id!r} has unknown category {layer.category!r}")
        if not _COLOR_RE.match(layer.color):
            raise CatalogError(f"layer {layer.id!r} color must be #RRGGBB, got {layer.color!r}")
        if layer.min_zoom is not None and (
            isinstance(layer.min_zoom, bool) or not isinstance(layer.min_zoom, (int, float)) or not 0 <= layer.min_zoom <= 22
        ):
            raise CatalogError(f"layer {layer.id!r} min_zoom must be a number between 0 and 22, got {layer.min_zoom!r}")
        parts = layer.file.split("/")
        if not layer.file.endswith(".parquet") or layer.file.startswith("/") or ".." in parts:
            raise CatalogError(f"layer {layer.id!r} file must be a relative .parquet path, got {layer.file!r}")
        layers.append(layer)

    layer_ids = [layer.id for layer in layers]
    if not layers or len(set(layer_ids)) != len(layer_ids):
        raise CatalogError("layers must be non-empty with unique ids")
    return Catalog(categories=categories, layers=layers)


def load_catalog(path: Path = CONFIG_PATH) -> Catalog:
    with open(path, encoding="utf-8") as f:
        return parse_catalog(json.load(f))


def volume_root(value: str) -> str:
    """把 Volume 名稱（catalog.schema.volume，app resource 注入的值）或路徑轉成 /Volumes/... 路徑。"""
    value = value.strip().rstrip("/")
    if value.startswith("/Volumes/"):
        return value
    parts = value.split(".")
    if len(parts) != 3 or not all(parts):
        raise ValueError(f"expected catalog.schema.volume or /Volumes/... path, got {value!r}")
    return "/Volumes/" + "/".join(parts)


def _json_default(value: Any) -> Any:
    if isinstance(value, bytes):
        return value.hex()
    return str(value)  # datetime, Decimal and other non-JSON scalars


def to_feature_collection(parquet_bytes: bytes, hidden_fields: tuple[str, ...] = ()) -> tuple[bytes, dict[str, Any]]:
    """GeoParquet（WKB geometry 欄）→ GeoJSON FeatureCollection（UTF-8 bytes）與摘要。

    - 屬性排除 geometry / bbox 與 hidden_fields，值為 None 或空字串的屬性不輸出。
    - 座標四捨五入到 COORD_DECIMALS 位；沒有幾何的列不輸出，數量記在 rows_without_geometry。
    - 回傳摘要：feature_count、rows_without_geometry、geometry_type（point / line / polygon）、bbox。
    - 同一個檔混有點、線、面時拋 ValueError（geoNormalize 會依幾何類型拆成不同檔）。
    """
    table = pq.read_table(io.BytesIO(parquet_bytes))
    geoms = shapely.from_wkb(table.column("geometry").to_numpy(zero_copy_only=False))
    has_geom = ~(shapely.is_missing(geoms) | shapely.is_empty(geoms))
    geoms = shapely.transform(geoms[has_geom], lambda coords: np.round(coords, COORD_DECIMALS))

    families = {_FAMILY[t] for t in shapely.get_type_id(geoms).tolist() if t in _FAMILY}
    if len(families) > 1:
        raise ValueError(f"mixed geometry types in one layer: {sorted(families)}")

    drop = [c for c in table.column_names if c in INTERNAL_COLUMNS or c in hidden_fields]
    rows = [row for row, keep in zip(table.drop_columns(drop).to_pylist(), has_geom) if keep]

    out = io.StringIO()
    out.write('{"type":"FeatureCollection","features":[')
    for i, (geometry, row) in enumerate(zip(shapely.to_geojson(geoms).tolist(), rows)):
        props = {k: v for k, v in row.items() if v is not None and v != ""}
        if i:
            out.write(",")
        out.write(f'{{"type":"Feature","id":{i},"geometry":{geometry},"properties":')
        out.write(json.dumps(props, ensure_ascii=False, separators=(",", ":"), default=_json_default))
        out.write("}")
    out.write("]}")

    bounds = shapely.total_bounds(geoms).tolist() if len(geoms) else None
    summary = {
        "feature_count": len(rows),
        "rows_without_geometry": int((~has_geom).sum()),
        "geometry_type": families.pop() if families else None,
        "bbox": None if bounds is None or any(np.isnan(bounds)) else [round(b, COORD_DECIMALS) for b in bounds],
    }
    return out.getvalue().encode("utf-8"), summary


class Reader(Protocol):
    """讀 geoready 檔案的介面：Databricks Volume（VolumeReader）或本機目錄（LocalReader）。"""

    def last_modified(self, rel_path: str) -> str: ...

    def read(self, rel_path: str) -> bytes: ...


class VolumeReader:
    """以 Databricks SDK 的 Files API 讀 Volume；app 上用 app service principal 的身分（自動注入的憑證）。"""

    def __init__(self, root: str, client: Any = None):
        self.root = volume_root(root)
        if client is None:
            from databricks.sdk import WorkspaceClient

            client = WorkspaceClient()
        self.client = client

    def last_modified(self, rel_path: str) -> str:
        return self.client.files.get_metadata(f"{self.root}/{rel_path}").last_modified or ""

    def read(self, rel_path: str) -> bytes:
        with self.client.files.download(f"{self.root}/{rel_path}").contents as stream:
            return stream.read()


class LocalReader:
    """讀本機目錄（結構與 geoready 相同），本機開發用。"""

    def __init__(self, root: str):
        self.root = Path(root)

    def last_modified(self, rel_path: str) -> str:
        mtime = (self.root / rel_path).stat().st_mtime
        return datetime.fromtimestamp(mtime, tz=timezone.utc).strftime("%a, %d %b %Y %H:%M:%S GMT")

    def read(self, rel_path: str) -> bytes:
        return (self.root / rel_path).read_bytes()


@dataclass
class LayerData:
    last_modified: str
    etag: str
    body_gzip: bytes
    summary: dict[str, Any]


@dataclass
class _Entry:
    lock: threading.Lock = field(default_factory=threading.Lock)
    data: LayerData | None = None
    error: str | None = None
    checked_at: float = float("-inf")


class LayerStore:
    """依圖層快取轉好的 GeoJSON；每隔 recheck_seconds 才檢查一次檔案的 last_modified，有變才重讀。"""

    def __init__(self, catalog: Catalog, reader: Reader, recheck_seconds: float = 300, clock: Callable[[], float] = time.monotonic):
        self.catalog = catalog
        self.reader = reader
        self.recheck_seconds = recheck_seconds
        self.clock = clock
        self._entries = {layer.id: _Entry() for layer in catalog.layers}

    def get(self, layer: LayerSpec) -> LayerData:
        """回傳圖層資料；讀檔或轉換失敗時拋例外（錯誤訊息也會留給 status 用）。"""
        entry = self._entries[layer.id]
        with entry.lock:
            if entry.data is not None and self.clock() - entry.checked_at < self.recheck_seconds:
                return entry.data
            try:
                last_modified = self.reader.last_modified(layer.file)
                if entry.data is None or entry.data.last_modified != last_modified:
                    body, summary = to_feature_collection(self.reader.read(layer.file), layer.hidden_fields)
                    etag = hashlib.sha256(body).hexdigest()[:32]
                    entry.data = LayerData(last_modified, etag, gzip.compress(body, 6), summary)
                entry.error = None
            except Exception as e:  # keep serving the last good copy if a recheck fails
                entry.error = f"{type(e).__name__}: {e}"
                if entry.data is None:
                    raise
                print(f"[giscovery-map] warning: refresh of {layer.id} failed, serving cached copy: {entry.error}")
            entry.checked_at = self.clock()
            return entry.data

    def status(self, layer: LayerSpec) -> dict[str, Any]:
        """圖層清單要顯示的資訊：更新時間、圖徵數、範圍；讀不到時帶 error。"""
        try:
            data = self.get(layer)
        except Exception:
            return {"error": self._entries[layer.id].error}
        return {"last_modified": data.last_modified, **data.summary}


def make_reader() -> Reader:
    """依環境變數決定資料來源：GEOREADY_LOCAL_DIR（本機目錄）優先，否則 GEOREADY_VOLUME。"""
    local_dir = os.environ.get("GEOREADY_LOCAL_DIR", "").strip()
    if local_dir:
        return LocalReader(local_dir)
    volume = os.environ.get("GEOREADY_VOLUME", "").strip()
    if not volume:
        raise RuntimeError("set GEOREADY_VOLUME (catalog.schema.volume) or GEOREADY_LOCAL_DIR")
    return VolumeReader(volume)
