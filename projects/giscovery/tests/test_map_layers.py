import gzip
import importlib.util
import io
import json
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

shapely = pytest.importorskip("shapely")

from map_layers import (  # noqa: E402
    CONFIG_PATH,
    CatalogError,
    LayerStore,
    LocalReader,
    load_catalog,
    parse_catalog,
    to_feature_collection,
    volume_root,
)

PROJECT_DIR = Path(__file__).resolve().parents[1]
APP_DIR = PROJECT_DIR / "apps" / "giscovery_map"
GEO_JSONL = PROJECT_DIR / "config" / "geo-config.jsonl"


def make_parquet(geoms, **columns) -> bytes:
    table = pa.table({**columns, "geometry": [None if g is None else shapely.to_wkb(g) for g in geoms]})
    buf = io.BytesIO()
    pq.write_table(table, buf)
    return buf.getvalue()


def minimal_catalog(**layer_overrides):
    layer = {"id": "a", "category": "c", "title": "A", "file": "a/a.parquet", "color": "#112233", **layer_overrides}
    return {"categories": [{"id": "c", "title": "C"}], "layers": [layer]}


# ---------- layers.json ----------


def test_shipped_catalog_is_valid():
    catalog = load_catalog(CONFIG_PATH)
    assert [c.id for c in catalog.categories] == ["finance", "disaster", "medical", "energy", "transport"]
    assert all(layer.category in {"finance", "disaster", "medical", "energy", "transport"} for layer in catalog.layers)


def test_catalog_covers_every_geo_config_task():
    # Every task geoNormalize writes to geoready has a layer, and every layer points at such a task
    tasks = {json.loads(line)["task_name"] for line in GEO_JSONL.read_text(encoding="utf-8").splitlines() if line.strip()}
    layer_tasks = {layer.file.split("/")[0] for layer in load_catalog(CONFIG_PATH).layers}
    assert layer_tasks == tasks


@pytest.mark.parametrize(
    "overrides, message",
    [
        ({"category": "nope"}, "unknown category"),
        ({"color": "red"}, "color"),
        ({"file": "../etl/a.parquet"}, "relative .parquet"),
        ({"file": "/Volumes/x/a.parquet"}, "relative .parquet"),
        ({"file": "a/a.csv"}, "relative .parquet"),
        ({"id": "a b"}, "must match"),
        ({"colour": "#112233"}, "unknown keys"),
        ({"min_zoom": 23}, "min_zoom"),
        ({"min_zoom": -1}, "min_zoom"),
        ({"min_zoom": "11"}, "min_zoom"),
        ({"min_zoom": True}, "min_zoom"),
    ],
)
def test_parse_catalog_rejects_invalid_layers(overrides, message):
    with pytest.raises(CatalogError, match=message):
        parse_catalog(minimal_catalog(**overrides))


def test_parse_catalog_rejects_duplicate_layer_ids():
    data = minimal_catalog()
    data["layers"].append(dict(data["layers"][0]))
    with pytest.raises(CatalogError, match="unique"):
        parse_catalog(data)


def test_public_layer_hides_volume_path():
    layer = parse_catalog(minimal_catalog(hidden_fields=["x"], note="n")).layers[0]
    assert layer.hidden_fields == ("x",)
    assert "file" not in layer.public() and layer.public()["note"] == "n"
    assert layer.public()["min_zoom"] is None
    assert parse_catalog(minimal_catalog(min_zoom=11)).layers[0].public()["min_zoom"] == 11


@pytest.mark.parametrize(
    "value, expected",
    [
        ("gis.giscovery.geoready", "/Volumes/gis/giscovery/geoready"),
        (" /Volumes/gis/giscovery/geoready/ ", "/Volumes/gis/giscovery/geoready"),
    ],
)
def test_volume_root(value, expected):
    assert volume_root(value) == expected


@pytest.mark.parametrize("value", ["gis.geoready", "", "gis..geoready"])
def test_volume_root_rejects_other_values(value):
    with pytest.raises(ValueError):
        volume_root(value)


# ---------- GeoParquet -> GeoJSON ----------


def test_to_feature_collection_points():
    data = make_parquet(
        [shapely.Point(121.1234567, 25.0000004), None, shapely.Point(120.5, 23.5)],
        name=["a", "b", ""],
        note=[None, "x", "y"],
        secret=["s", "s", "s"],
        bbox=[1, 2, 3],
    )
    body, summary = to_feature_collection(data, hidden_fields=("secret",))
    fc = json.loads(body)
    assert summary == {
        "feature_count": 2,
        "rows_without_geometry": 1,
        "geometry_type": "point",
        "bbox": [120.5, 23.5, 121.123457, 25.0],
    }
    assert [f["id"] for f in fc["features"]] == [0, 1]
    assert fc["features"][0]["geometry"] == {"type": "Point", "coordinates": [121.123457, 25.0]}
    # None / "" values, internal columns and hidden fields are not emitted
    assert fc["features"][0]["properties"] == {"name": "a"}
    assert fc["features"][1]["properties"] == {"note": "y"}


def test_to_feature_collection_multi_geometries_share_a_family():
    square = shapely.box(120, 23, 121, 24)
    data = make_parquet([square, shapely.MultiPolygon([square, shapely.box(122, 23, 122.5, 23.5)])], n=[1, 2])
    _, summary = to_feature_collection(data)
    assert summary["geometry_type"] == "polygon"
    assert summary["bbox"] == [120.0, 23.0, 122.5, 24.0]


def test_to_feature_collection_rejects_mixed_families():
    data = make_parquet([shapely.Point(120, 23), shapely.LineString([(120, 23), (121, 24)])], n=[1, 2])
    with pytest.raises(ValueError, match="mixed geometry types"):
        to_feature_collection(data)


def test_to_feature_collection_without_geometries():
    _, summary = to_feature_collection(make_parquet([None], n=[1]))
    assert summary == {"feature_count": 0, "rows_without_geometry": 1, "geometry_type": None, "bbox": None}


# ---------- LayerStore ----------


class FakeReader:
    def __init__(self, files):
        self.files = files  # rel_path -> (last_modified, bytes)
        self.reads = 0
        self.fail = False

    def last_modified(self, rel_path):
        if self.fail:
            raise OSError("volume unavailable")
        return self.files[rel_path][0]

    def read(self, rel_path):
        self.reads += 1
        return self.files[rel_path][1]


@pytest.fixture
def store_setup():
    catalog = parse_catalog(minimal_catalog())
    reader = FakeReader({"a/a.parquet": ("t1", make_parquet([shapely.Point(120, 23)], n=[1]))})
    now = [0.0]
    store = LayerStore(catalog, reader, recheck_seconds=60, clock=lambda: now[0])
    return store, reader, catalog.layers[0], now


def test_layer_store_caches_until_recheck_and_file_change(store_setup):
    store, reader, layer, now = store_setup
    first = store.get(layer)
    assert json.loads(gzip.decompress(first.body_gzip))["features"][0]["properties"] == {"n": 1}
    now[0] = 30
    assert store.get(layer) is first and reader.reads == 1  # within recheck window: no I/O
    now[0] = 90
    assert store.get(layer) is first and reader.reads == 1  # rechecked, file unchanged: not re-read
    reader.files["a/a.parquet"] = ("t2", make_parquet([shapely.Point(121, 24)], n=[2]))
    now[0] = 200
    second = store.get(layer)
    assert reader.reads == 2 and second.etag != first.etag and second.last_modified == "t2"


def test_layer_store_serves_cached_copy_when_refresh_fails(store_setup):
    store, reader, layer, now = store_setup
    first = store.get(layer)
    reader.fail = True
    now[0] = 120
    assert store.get(layer) is first
    assert store.status(layer)["feature_count"] == 1


def test_layer_store_reports_error_without_cached_copy(store_setup):
    store, reader, layer, _ = store_setup
    reader.fail = True
    with pytest.raises(OSError):
        store.get(layer)
    assert store.status(layer) == {"error": "OSError: volume unavailable"}


def test_local_reader(tmp_path):
    (tmp_path / "a").mkdir()
    (tmp_path / "a" / "a.parquet").write_bytes(b"x")
    reader = LocalReader(str(tmp_path))
    assert reader.read("a/a.parquet") == b"x"
    assert reader.last_modified("a/a.parquet").endswith(" GMT")


# ---------- HTTP API ----------


@pytest.fixture
def client(tmp_path, monkeypatch):
    testclient = pytest.importorskip("fastapi.testclient")
    catalog = load_catalog(CONFIG_PATH)
    for layer in catalog.layers:
        path = tmp_path / layer.file
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(make_parquet([shapely.Point(120.5, 23.5)], name=[layer.id]))
    monkeypatch.setenv("GEOREADY_LOCAL_DIR", str(tmp_path))
    # Load app.py under a private name so nothing named "app" is left in sys.modules
    spec = importlib.util.spec_from_file_location("giscovery_map_app_under_test", APP_DIR / "app.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    with testclient.TestClient(module.app) as c:
        c.app_module = module
        yield c


def test_api_catalog_lists_layers_with_status(client):
    body = client.get("/api/catalog").json()
    assert [c["id"] for c in body["categories"]] == ["finance", "disaster", "medical", "energy", "transport"]
    atm = next(layer for layer in body["layers"] if layer["id"] == "cathayATM")
    assert atm["status"]["feature_count"] == 1 and atm["status"]["geometry_type"] == "point"
    assert "file" not in atm


def test_api_layer_gzip_etag_and_404(client):
    res = client.get("/api/layers/cathayATM")
    assert res.status_code == 200 and res.headers["content-encoding"] == "gzip"
    assert res.json()["features"][0]["properties"] == {"name": "cathayATM"}
    etag = res.headers["etag"]
    assert client.get("/api/layers/cathayATM", headers={"If-None-Match": etag}).status_code == 304
    plain = client.get("/api/layers/cathayATM", headers={"Accept-Encoding": "identity"})
    assert "content-encoding" not in plain.headers and plain.json()["type"] == "FeatureCollection"
    assert client.get("/api/layers/nope").status_code == 404


def test_frontend_is_served_and_revalidated(client):
    res = client.get("/")
    assert res.status_code == 200 and "app.js" in res.text
    assert client.get("/app.css").headers["cache-control"] == "no-cache"
    # every icon linked from index.html is served
    for icon in ("favicon.svg", "favicon-32.png", "apple-touch-icon.png"):
        assert f'href="{icon}"' in res.text and client.get(f"/{icon}").status_code == 200


def test_api_search(client, monkeypatch):
    from geosearch import SearchError

    calls = []

    def fake_search(q):
        calls.append(q)
        if q == "down":
            raise SearchError("Nominatim HTTP 503")
        if q.strip() == "":
            raise ValueError("query must be 1-200 characters")
        return [{"name": "Taipei 101", "lon": 121.56, "lat": 25.03, "bbox": [121.5, 25.0, 121.6, 25.1], "kind": "attraction"}]

    app_module = client.app_module
    monkeypatch.setattr(app_module.place_search, "search", fake_search)
    body = client.get("/api/search", params={"q": "Taipei 101"}).json()
    assert body["results"][0]["name"] == "Taipei 101"
    assert client.get("/api/search", params={"q": "down"}).status_code == 502
    assert client.get("/api/search", params={"q": "  "}).status_code == 400
    assert client.get("/api/search").status_code == 422
    assert client.get("/api/search", params={"q": "x" * 201}).status_code == 422
    assert calls == ["Taipei 101", "down", "  "]
