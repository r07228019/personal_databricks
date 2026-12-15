import json
import urllib.error
import urllib.parse

import pytest

from geosearch import MAX_QUERY_LENGTH, PlaceSearch, SearchError, format_tw_address, normalize_query, parse_results

TAIPEI_101 = {
    "display_name": "台北101, 信義路五段, 信義區, 臺北市, 臺灣",
    "lat": "25.0336",
    "lon": "121.5648",
    "boundingbox": ["25.0330", "25.0342", "121.5640", "121.5656"],
    "category": "tourism",
    "type": "attraction",
}


class FakeNominatim:
    def __init__(self, body=None, error=None):
        self.body = body if body is not None else [TAIPEI_101]
        self.error = error
        self.urls = []

    def __call__(self, url, timeout):
        self.urls.append(url)
        if self.error:
            raise self.error
        return json.dumps(self.body).encode()


@pytest.fixture
def clock():
    now = [100.0]
    sleeps = []

    def sleep(seconds):
        sleeps.append(seconds)
        now[0] += seconds

    return now, sleeps, sleep


def make_search(fetch, clock, **kwargs):
    now, _, sleep = clock
    return PlaceSearch(fetch, clock=lambda: now[0], sleep=sleep, **kwargs)


def test_parse_results_reorders_bbox_to_west_south_east_north():
    assert parse_results([TAIPEI_101]) == [
        {
            "name": TAIPEI_101["display_name"],
            "lon": 121.5648,
            "lat": 25.0336,
            "bbox": [121.5640, 25.0330, 121.5656, 25.0342],
            "kind": "attraction",
        }
    ]


def test_search_is_worldwide_without_language_restriction(clock):
    fetch = FakeNominatim()
    make_search(fetch, clock).search("  Taipei   101 ")
    params = urllib.parse.parse_qs(urllib.parse.urlsplit(fetch.urls[0]).query)
    assert params == {"q": ["Taipei 101"], "format": ["jsonv2"], "limit": ["8"]}


def test_search_caches_results_case_insensitively_including_empty(clock):
    fetch = FakeNominatim(body=[])
    search = make_search(fetch, clock)
    assert search.search("Nowhere") == []
    assert search.search(" nowhere ") == []
    assert len(fetch.urls) == 1 and search.api_calls == 1


def test_search_cache_expires(clock):
    now, _, _ = clock
    fetch = FakeNominatim()
    search = make_search(fetch, clock, cache_seconds=60)
    search.search("a")
    now[0] += 61
    search.search("a")
    assert len(fetch.urls) == 2


def test_search_cache_is_bounded(clock):
    fetch = FakeNominatim()
    search = make_search(fetch, clock, cache_size=2)
    for q in ("a", "b", "c"):
        search.search(q)
    search.search("a")  # evicted as least recently used
    assert len(fetch.urls) == 4


def test_search_waits_between_calls(clock):
    now, sleeps, _ = clock
    search = make_search(FakeNominatim(), clock, min_interval=1.0)
    search.search("a")
    now[0] += 0.25
    search.search("b")
    assert sleeps == [pytest.approx(0.75)]
    now[0] += 5
    search.search("c")
    assert len(sleeps) == 1


@pytest.mark.parametrize("q", ["", "   ", "x" * (MAX_QUERY_LENGTH + 1)])
def test_search_rejects_bad_queries(clock, q):
    with pytest.raises(ValueError):
        make_search(FakeNominatim(), clock).search(q)


@pytest.mark.parametrize(
    "error, message",
    [
        (urllib.error.HTTPError("u", 429, "Too Many Requests", {}, None), "HTTP 429"),
        (urllib.error.URLError("no route"), "cannot reach Nominatim"),
        (TimeoutError("timed out"), "cannot reach Nominatim"),
    ],
)
def test_search_wraps_upstream_errors_and_does_not_cache_them(clock, error, message):
    fetch = FakeNominatim(error=error)
    search = make_search(fetch, clock)
    with pytest.raises(SearchError, match=message):
        search.search("a")
    fetch.error = None
    assert search.search("a")[0]["kind"] == "attraction"


def test_search_rejects_malformed_response(clock):
    with pytest.raises(SearchError, match="unexpected"):
        make_search(FakeNominatim(body=[{"display_name": "x"}]), clock).search("a")


def test_normalize_query():
    assert normalize_query(" a \t b\n") == "a b"


@pytest.mark.parametrize(
    "q, expected",
    [
        ("臺北市信義區市府路1號", "臺北市, 信義區, 市府路 1 號"),
        ("台北市 信義區 市府路１號", "台北市, 信義區, 市府路 1 號"),  # spaces, full-width digit
        ("110臺北市信義區西村里1鄰市府路1號", "臺北市, 信義區, 市府路 1 號"),  # postcode, village/neighbourhood
        ("臺北市大安區忠孝東路四段216巷27弄16號3樓", "臺北市, 大安區, 忠孝東路四段216巷27弄 16 號"),
        ("新北市板橋區中山路一段161號之1", "新北市, 板橋區, 中山路一段 161 號"),
        ("高雄市前金區中正四路211號5F", "高雄市, 前金區, 中正四路 211 號"),
        ("彰化縣員林市中山路二段2號", "彰化縣, 員林市, 中山路二段 2 號"),
        ("臺北市市民大道三段8號", "臺北市, 市民大道三段 8 號"),  # street name starting with 市
        ("重慶南路一段122號", "重慶南路一段 122 號"),
        ("台北101", None),
        ("臺北市信義區", None),
        ("Eiffel Tower", None),
        ("東京タワー", None),
    ],
)
def test_format_tw_address(q, expected):
    assert format_tw_address(q) == expected


def test_search_sends_reformatted_tw_address_and_caches_by_it(clock):
    fetch = FakeNominatim()
    search = make_search(fetch, clock)
    search.search("臺北市信義區市府路1號")
    search.search("臺北市 信義區 市府路 1 號")
    params = urllib.parse.parse_qs(urllib.parse.urlsplit(fetch.urls[0]).query)
    assert params["q"] == ["臺北市, 信義區, 市府路 1 號"] and len(fetch.urls) == 1
