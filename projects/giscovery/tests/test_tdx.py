import json
from pathlib import Path

import pytest
import requests

from giscovery_crawler import tdx

PROJECT_DIR = Path(__file__).resolve().parents[1]
CRAWLER_JSONL = PROJECT_DIR / "config" / "crawler-config.jsonl"
GEO_JSONL = PROJECT_DIR / "config" / "geo-config.jsonl"
TDX_TASKS = [
    "railStation", "railNetwork", "airport", "port", "bikeNetwork",
    "freewayNetwork", "expresswayNetwork", "provincialRoadNetwork",
]


def _jsonl(path):
    return {d["task_name"]: d for d in (json.loads(line) for line in path.read_text(encoding="utf-8").splitlines() if line.strip())}


def _fc(*features):
    return {"type": "FeatureCollection", "features": list(features)}


def _point(props):
    return {"type": "Feature", "geometry": {"type": "Point", "coordinates": [121.0, 25.0]}, "properties": props}


# ---------- repo config ----------


@pytest.mark.parametrize("task_name", TDX_TASKS)
def test_repo_tdx_tasks_are_valid(task_name):
    crawler, geo = _jsonl(CRAWLER_JSONL), _jsonl(GEO_JSONL)
    cfg = tdx.parse_task_config(crawler[task_name])
    assert cfg.secret_scope == "gis-scope"
    assert geo[task_name]["reader"] == "vector"
    assert crawler[task_name]["to_etl"] == "false"
    # Monthly on the 5th; one job per key, so the schedules must not collide on the shared rate limit
    assert crawler[task_name]["schedule"].split()[2:4] == ["5", "*"]


def test_repo_tdx_schedules_are_staggered():
    crawler = _jsonl(CRAWLER_JSONL)
    starts = [tuple(crawler[t]["schedule"].split()[:2]) for t in TDX_TASKS]
    assert len(set(starts)) == len(starts)


# ---------- config parsing / url ----------


def _params(**overrides):
    params = {
        "task_name": "demo",
        "download_url": "https://tdx.transportdata.tw/api/basic/V3/Map/Demo/{key}",
        "tdx_keys": ["A", "B"],
        "file_format": "geojson",
    }
    params.update(overrides)
    return {k: v for k, v in params.items() if v is not None}


@pytest.mark.parametrize(
    "overrides, message",
    [
        ({"download_url": "https://example.com/x"}, "TDX API"),
        ({"download_url": "https://tdx.transportdata.tw/api/basic/V3/Map/Demo/{key}?$format=JSON"}, r"\$format"),
        ({"download_url": "https://tdx.transportdata.tw/api/basic/V3/Map/Demo/{key}?$top=10"}, r"\$top"),
        ({"tdx_format": "xml"}, "tdx_format"),
        ({"file_format": "json"}, "geojson"),
        ({"tdx_keys": None}, "同時有"),
        ({"download_url": "https://tdx.transportdata.tw/api/basic/V3/Map/Demo"}, "同時有"),
        ({"tdx_keys": ["A", "A"]}, "重複"),
        ({"tdx_keys": "A"}, "清單"),
    ],
)
def test_parse_task_config_rejects_invalid(overrides, message):
    with pytest.raises(ValueError, match=message):
        tdx.parse_task_config(_params(**overrides))


def test_build_url_adds_format_and_top_and_quotes_key():
    top = f"$top={tdx.TOP_LIMIT}"
    assert tdx.build_url("https://h/api/x") == f"https://h/api/x?$format=GEOJSON&{top}"
    assert tdx.build_url("https://h/api/x?$select=a") == f"https://h/api/x?$select=a&$format=GEOJSON&{top}"
    assert tdx.build_url("https://h/api/{key}", "a b") == f"https://h/api/a%20b?$format=GEOJSON&{top}"
    assert tdx.build_url("https://h/api/{key}", "A", "json_wkt") == f"https://h/api/A?$format=JSON&{top}"


@pytest.mark.parametrize(
    "wkt, geometry, dropped",
    [
        ("POINT (121.5 25.0)", {"type": "Point", "coordinates": [121.5, 25.0]}, 0),
        ("LINESTRING (1 2, 3 4)", {"type": "LineString", "coordinates": [[1, 2], [3, 4]]}, 0),
        ("LINESTRING (1 2)", None, 1),
        ("MULTILINESTRING ((1 2, 3 4), (5 6, 7 8))", {"type": "MultiLineString", "coordinates": [[[1, 2], [3, 4]], [[5, 6], [7, 8]]]}, 0),
        # TDX bikeway data: a one-point part makes TDX's own GeoJSON conversion fail with HTTP 500
        ("MULTILINESTRING ((121.49 25.24), (121.5 25.25, 121.6 25.26))", {"type": "MultiLineString", "coordinates": [[[121.5, 25.25], [121.6, 25.26]]]}, 1),
        ("MULTILINESTRING ((1 2), (3 4))", None, 2),
        ("MULTILINESTRING Z ((1 2 9, 3 4 9))", {"type": "MultiLineString", "coordinates": [[[1, 2], [3, 4]]]}, 0),
        ("MULTILINESTRING EMPTY", None, 0),
        ("", None, 0),
        (None, None, 0),
    ],
)
def test_wkt_to_geojson(wkt, geometry, dropped):
    assert tdx.wkt_to_geojson(wkt) == (geometry, dropped)


@pytest.mark.parametrize("wkt", ["POLYGON ((0 0, 1 0, 1 1, 0 0))", "LINESTRING (1 x, 2 3)", "LINESTRING (1, 2 3)"])
def test_wkt_to_geojson_rejects_unsupported_or_malformed(wkt):
    with pytest.raises(ValueError):
        tdx.wkt_to_geojson(wkt)


def test_flatten_properties_unwraps_model_and_nested_values():
    flat = tdx.flatten_properties({"model": {"StationID": "1", "Name": {"Zh_tw": "台南", "En": "Tainan"}, "Tags": [1, 2]}})
    assert flat == {"StationID": "1", "Name_Zh_tw": "台南", "Name_En": "Tainan", "Tags": "[1, 2]"}
    assert tdx.flatten_properties({"a": 1}) == {"a": 1}
    assert tdx.flatten_properties(None) == {}


# ---------- collect / main ----------


class FakeClient:
    def __init__(self, responses):
        self.responses = responses
        self.urls = []
        self.data_calls = 0

    def get_json(self, url, label):
        self.urls.append(url)
        self.data_calls += 1
        response = self.responses[len(self.urls) - 1]
        if isinstance(response, Exception):
            raise response
        return response


class FakeSink:
    def __init__(self):
        self.files = {}

    def write(self, file_name, content, encoding="utf-8"):
        self.files[file_name] = content
        return f"/sink/{file_name}"


def test_main_merges_every_key_into_one_geojson():
    client = FakeClient([_fc(_point({"model": {"StationID": "1"}})), _fc(), _fc(_point({"model": {"StationID": "2"}}))])
    sink = FakeSink()
    params = _params(tdx_keys=["A", "B", "C"], tdx_key_field="OperatorCode")
    assert tdx.main(sink, params, secrets=None, client=client) == ["/sink/demo.geojson"]
    assert client.urls[0] == "https://tdx.transportdata.tw/api/basic/V3/Map/Demo/A?$format=GEOJSON&$top=1000000"
    data = json.loads(sink.files["demo.geojson"])
    assert [f["properties"] for f in data["features"]] == [
        {"OperatorCode": "A", "StationID": "1"},
        {"OperatorCode": "C", "StationID": "2"},
    ]


def test_main_json_wkt_converts_records_and_repairs_one_point_parts():
    records_a = [
        {"RoadName": "a", "Geometry": "MULTILINESTRING ((121 25), (121 25, 121.1 25.1))", "Name": {"Zh_tw": "甲"}},
        {"RoadName": "b", "Geometry": "MULTILINESTRING ((121 25))"},  # nothing drawable: skipped
    ]
    client = FakeClient([records_a, []])
    sink = FakeSink()
    params = _params(tdx_keys=["Taipei", "Lienchiang"], tdx_key_field="CityCode", tdx_format="json_wkt")
    tdx.main(sink, params, None, client=client)
    assert client.urls[0].endswith("/Taipei?$format=JSON&$top=1000000")
    (feature,) = json.loads(sink.files["demo.geojson"])["features"]
    assert feature["geometry"] == {"type": "MultiLineString", "coordinates": [[[121, 25], [121.1, 25.1]]]}
    assert feature["properties"] == {"CityCode": "Taipei", "RoadName": "a", "Name_Zh_tw": "甲"}


@pytest.mark.parametrize(
    "response, message",
    [({"type": "FeatureCollection", "features": []}, "JSON 陣列"), (["x"], "物件"), ([{"Geometry": "POLYGON ((0 0, 1 1, 0 0))"}], "WKT")],
)
def test_main_json_wkt_rejects_unexpected_responses(response, message):
    sink = FakeSink()
    with pytest.raises(tdx.TdxError, match=message):
        tdx.main(sink, _params(tdx_keys=["A"], tdx_format="json_wkt"), None, client=FakeClient([response]))
    assert sink.files == {}


def test_main_fails_when_a_response_reaches_the_top_limit(monkeypatch):
    monkeypatch.setattr(tdx, "TOP_LIMIT", 2)
    sink = FakeSink()
    with pytest.raises(tdx.TdxError, match="截斷"):
        tdx.main(sink, _params(tdx_keys=["A"]), None, client=FakeClient([_fc(_point({}), _point({}))]))
    assert sink.files == {}


def test_main_without_keys_calls_once():
    client = FakeClient([_fc(_point({"model": {"AirportID": "TPE"}}))])
    sink = FakeSink()
    tdx.main(sink, _params(download_url="https://tdx.transportdata.tw/api/basic/V3/Map/Air", tdx_keys=None), None, client=client)
    assert client.urls == ["https://tdx.transportdata.tw/api/basic/V3/Map/Air?$format=GEOJSON&$top=1000000"]
    assert json.loads(sink.files["demo.geojson"])["features"][0]["properties"] == {"AirportID": "TPE"}


@pytest.mark.parametrize(
    "responses, message",
    [
        ([_fc(), _fc()], "都沒有資料"),
        ([_fc(_point({})), {"message": "quota exceeded"}], "FeatureCollection"),
        ([_fc(_point({})), tdx.TdxError("demo[B]: HTTP 403")], "403"),
    ],
)
def test_main_writes_nothing_when_any_call_fails(responses, message):
    sink = FakeSink()
    with pytest.raises(tdx.TdxError, match=message):
        tdx.main(sink, _params(), None, client=FakeClient(responses))
    assert sink.files == {}


def test_main_reads_credentials_from_secret_scope(monkeypatch):
    seen = {}

    class Recorder(FakeClient):
        def __init__(self, client_id, client_secret):
            seen["creds"] = (client_id, client_secret)
            super().__init__([_fc(_point({}))])

    monkeypatch.setattr(tdx, "TdxClient", Recorder)
    tdx.main(FakeSink(), _params(tdx_keys=["A"]), lambda scope, key: f"{scope}/{key}")
    assert seen["creds"] == ("gis-scope/tdx-client-id", "gis-scope/tdx-client-secret")


# ---------- TdxClient: token, throttling, retries ----------


class FakeResponse:
    def __init__(self, status_code=200, body=None, headers=None):
        self.status_code = status_code
        self._body = body if body is not None else {}
        self.text = json.dumps(self._body)
        self.content = self.text.encode()
        self.headers = headers or {}

    def json(self):
        return self._body


class FakeSession:
    def __init__(self, responses):
        self.responses = list(responses)
        self.calls = []

    def request(self, method, url, **kwargs):
        self.calls.append((method, url, kwargs))
        response = self.responses.pop(0)
        if isinstance(response, Exception):
            raise response
        return response


class FakeClock:
    def __init__(self):
        self.now = 0.0
        self.sleeps = []

    def sleep(self, seconds):
        self.sleeps.append(seconds)
        self.now += seconds

    def __call__(self):
        return self.now


def _client(responses, **kwargs):
    clock = FakeClock()
    session = FakeSession(responses)
    client = tdx.TdxClient("id", "secret", session=session, sleep=clock.sleep, clock=clock, **kwargs)
    return client, session, clock


TOKEN = FakeResponse(body={"access_token": "tok"})


def test_client_caches_token_and_spaces_calls():
    client, session, clock = _client([TOKEN, FakeResponse(body=_fc()), FakeResponse(body=_fc())])
    client.get_json("https://h/a", "a")
    client.get_json("https://h/b", "b")
    assert [c[0] for c in session.calls] == ["POST", "GET", "GET"]
    assert session.calls[0][2]["data"]["grant_type"] == "client_credentials"
    assert session.calls[1][2]["headers"]["authorization"] == "Bearer tok"
    assert clock.sleeps == [tdx.MIN_INTERVAL_SECONDS, tdx.MIN_INTERVAL_SECONDS]
    assert client.data_calls == 2


def test_client_retries_rate_limit_and_server_errors():
    client, session, clock = _client(
        [TOKEN, FakeResponse(429), requests.Timeout("slow"), FakeResponse(body=_fc())], min_interval=0
    )
    assert client.get_json("https://h/a", "a") == _fc()
    assert clock.sleeps == [tdx.RETRY_WAIT_SECONDS, tdx.RETRY_WAIT_SECONDS * 2]
    assert client.retries == 2


def test_client_gives_up_after_max_attempts():
    client, session, _ = _client([TOKEN] + [FakeResponse(503)] * 4, min_interval=0)
    with pytest.raises(tdx.TdxError, match="重試 3 次後仍失敗"):
        client.get_json("https://h/a", "a")
    assert len(session.calls) == 5


@pytest.mark.parametrize("status", [401, 403, 404])
def test_client_does_not_retry_other_errors(status):
    client, session, _ = _client([TOKEN, FakeResponse(status, body={"message": "no"})], min_interval=0)
    with pytest.raises(tdx.TdxError, match=f"HTTP {status}"):
        client.get_json("https://h/a", "a")
    assert len(session.calls) == 2


def test_client_rejects_token_response_without_access_token():
    client, _, _ = _client([FakeResponse(body={"error": "invalid_client"})], min_interval=0)
    with pytest.raises(tdx.TdxError, match="access_token"):
        client.token()


def test_client_requires_credentials():
    with pytest.raises(ValueError):
        tdx.TdxClient("", "secret")
