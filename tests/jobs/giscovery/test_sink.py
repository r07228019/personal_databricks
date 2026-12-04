from unittest.mock import patch

import pytest

from giscovery_crawler.sink import InvalidContentError, VolumeSink, validate_content

BLOCKED_PAGE = (
    b"<html><head><title>Request Rejected</title></head><body>The requested URL was rejected."
    b" Please contact:webroot@ms2.wra.gov.tw.<br><br>Your support ID is: 1</body></html>"
)


def test_paths():
    sink = VolumeSink(catalog="gis", schema="giscovery", volume="crawlersink", task_name="cathayATM")
    assert sink.base_dir == "/Volumes/gis/giscovery/crawlersink/cathayATM"
    assert sink.path_for("cathayATM.json") == "/Volumes/gis/giscovery/crawlersink/cathayATM/cathayATM.json"


def test_write_str_and_bytes(tmp_path):
    sink = VolumeSink(catalog="c", schema="s", volume="v", task_name="t")
    with patch("giscovery_crawler.sink.volume_path", return_value=str(tmp_path / "t")):
        p1 = sink.write("a.txt", "中文", encoding="utf-8")
        p2 = sink.write("b.bin", b"\x00\x01")
        assert sink.exists("a.txt") and sink.exists("b.bin") and not sink.exists("c")
    assert open(p1, "rb").read() == "中文".encode()
    assert open(p2, "rb").read() == b"\x00\x01"
    assert [w.size for w in sink.written] == [6, 2]


@pytest.mark.parametrize(
    "name, content",
    [
        ("a.kml", b'<?xml version="1.0" encoding="UTF-8"?>\n<kml xmlns="http://www.opengis.net/kml/2.2"></kml>'),
        ("a.kml", b"\xef\xbb\xbf  <kml></kml>"),
        ("a.zip", b"PK\x03\x04rest"),
        ("a.ods", b"PK\x03\x04rest"),
        ("a.json", '{"縣市": [1]}'.encode("utf-8")),
        ("a.csv", "縣市別,ALOS\n臺北市,6.1\n".encode("big5")),
        ("CWB_1059_x.dat", b"\x00\x01binary"),
        ("a.html", BLOCKED_PAGE),
    ],
)
def test_validate_content_accepts(name, content):
    validate_content(name, content)


@pytest.mark.parametrize(
    "name, content, reason",
    [
        ("a.kml", BLOCKED_PAGE, "HTML"),
        ("a.csv", b"  <!DOCTYPE html><html></html>", "HTML"),
        ("a.zip", BLOCKED_PAGE, "HTML"),
        ("a.zip", b"not a zip", "zip"),
        ("a.ods", b"\x00\x01", "zip"),
        ("a.kml", b"plain text", "XML"),
        ("a.kml", b'<?xml version="1.0"?><gml/>', "<kml>"),
        ("a.json", b"{broken", "JSON"),
        ("a.csv", b"", "空"),
    ],
)
def test_validate_content_rejects(name, content, reason):
    with pytest.raises(InvalidContentError, match=reason):
        validate_content(name, content)


def test_write_rejects_blocked_page_and_keeps_existing_file(tmp_path):
    sink = VolumeSink(catalog="c", schema="s", volume="v", task_name="t")
    good = b'<?xml version="1.0"?><kml></kml>'
    with patch("giscovery_crawler.sink.volume_path", return_value=str(tmp_path / "t")):
        path = sink.write("t.kml", good)
        with pytest.raises(InvalidContentError):
            sink.write("t.kml", BLOCKED_PAGE)
    assert open(path, "rb").read() == good
    assert len(sink.written) == 1
