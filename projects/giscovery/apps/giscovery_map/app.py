"""giscovery map：把 geoready 的 GeoParquet 圖層顯示在互動式底圖上的 Databricks App（FastAPI）。

API：
- GET /api/catalog            類別、圖層設定與各圖層狀態（更新時間、圖徵數、範圍）
- GET /api/layers/{layer_id}  圖層的 GeoJSON（gzip，支援 ETag / 304）
- GET /api/search?q=...       地點 / 地址搜尋（代查 OSM Nominatim，見 geosearch.py）
- GET /api/health             健康檢查
其餘路徑是 static/ 的前端（MapLibre GL JS）。
"""

import gzip
import os
import threading
from concurrent.futures import ThreadPoolExecutor
from contextlib import asynccontextmanager
from pathlib import Path

from fastapi import FastAPI, HTTPException, Query, Request, Response
from fastapi.staticfiles import StaticFiles

from geosearch import MAX_QUERY_LENGTH, PlaceSearch, SearchError
from map_layers import LayerStore, load_catalog, make_reader

STATIC_DIR = Path(__file__).with_name("static")

catalog = load_catalog()
store = LayerStore(catalog, make_reader(), recheck_seconds=float(os.environ.get("LAYER_RECHECK_SECONDS", "300")))
place_search = PlaceSearch()


def _statuses() -> dict[str, dict]:
    with ThreadPoolExecutor(max_workers=4) as pool:
        return dict(zip((layer.id for layer in catalog.layers), pool.map(store.status, catalog.layers)))


@asynccontextmanager
async def lifespan(_: FastAPI):
    # Load every layer in the background so the first page load does not wait for the downloads
    threading.Thread(target=_statuses, name="warm-cache", daemon=True).start()
    yield


app = FastAPI(title="giscovery map", docs_url=None, redoc_url=None, openapi_url=None, lifespan=lifespan)


@app.get("/api/health")
def health() -> dict:
    return {"status": "ok"}


@app.get("/api/catalog")
def get_catalog() -> dict:
    statuses = _statuses()
    return {
        "categories": [{"id": c.id, "title": c.title} for c in catalog.categories],
        "layers": [{**layer.public(), "status": statuses[layer.id]} for layer in catalog.layers],
    }


@app.get("/api/layers/{layer_id}")
def get_layer(layer_id: str, request: Request) -> Response:
    layer = catalog.layer(layer_id)
    if layer is None:
        raise HTTPException(status_code=404, detail=f"unknown layer {layer_id!r}")
    try:
        data = store.get(layer)
    except Exception as e:
        raise HTTPException(status_code=502, detail=f"cannot load layer {layer_id!r}: {type(e).__name__}: {e}") from e

    etag = f'"{data.etag}"'
    headers = {"ETag": etag, "Cache-Control": "no-cache", "Vary": "Accept-Encoding"}
    if request.headers.get("if-none-match") == etag:
        return Response(status_code=304, headers=headers)
    if "gzip" not in request.headers.get("accept-encoding", ""):
        return Response(gzip.decompress(data.body_gzip), media_type="application/geo+json", headers=headers)
    return Response(data.body_gzip, media_type="application/geo+json", headers={**headers, "Content-Encoding": "gzip"})


@app.get("/api/search")
def search(q: str = Query(..., min_length=1, max_length=MAX_QUERY_LENGTH)) -> dict:
    try:
        results = place_search.search(q)
    except ValueError as e:
        raise HTTPException(status_code=400, detail=str(e)) from e
    except SearchError as e:
        raise HTTPException(status_code=502, detail=str(e)) from e
    return {"query": q, "results": results}


class RevalidatedStaticFiles(StaticFiles):
    """前端檔案每次都向伺服器確認（ETag / Last-Modified，沒變回 304），部署新版後瀏覽器不會沿用舊檔。"""

    def file_response(self, *args, **kwargs) -> Response:
        response = super().file_response(*args, **kwargs)
        response.headers["Cache-Control"] = "no-cache"
        return response


app.mount("/", RevalidatedStaticFiles(directory=STATIC_DIR, html=True), name="static")


if __name__ == "__main__":
    import uvicorn

    uvicorn.run(app, host="0.0.0.0", port=int(os.environ.get("DATABRICKS_APP_PORT", "8000")))
