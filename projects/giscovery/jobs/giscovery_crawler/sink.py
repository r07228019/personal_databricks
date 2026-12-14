"""把下載內容寫進 UC Volume，取代原本的 S3 crawlersink bucket。

每支爬蟲的檔案都放在 /Volumes/<catalog>/<schema>/<volume>/<task_name>/ 底下，
檔名規則沿用原本 S3 的 key（多數是 <task_name>.<file_format>）。

寫入前會先檢查內容（validate_content）：來源網站擋掉連線時常回 HTTP 200 的 HTML 錯誤頁
（例如水利署防火牆的 Request Rejected），不檢查就會把錯誤頁存成資料、覆蓋掉原本正確的檔案。
檢查不過就拋 InvalidContentError，既有檔案維持不動，job 標為失敗。
"""

import json
import os
from dataclasses import dataclass, field

from common.storage import WriteResult, volume_path, write_bytes


ZIP_SIGNATURE = b"PK\x03\x04"
# Extensions whose content is a zip container
ZIP_EXTENSIONS = {".zip", ".ods", ".xlsx", ".docx", ".kmz"}
JSON_EXTENSIONS = {".json", ".geojson"}
XML_EXTENSIONS = {".kml", ".xml", ".gml"}
_HEAD_BYTES = 1024


class InvalidContentError(ValueError):
    """下載內容與副檔名不符（例如拿到 HTML 錯誤頁），不寫入。"""


def _head(content: bytes) -> bytes:
    return content[:_HEAD_BYTES].lstrip(b"\xef\xbb\xbf").lstrip()


def validate_content(file_name: str, content: bytes) -> None:
    """依副檔名檢查內容，不符就拋 InvalidContentError。

    - 所有檔案：不可為空、開頭不可是 HTML（<!doctype html / <html），.html / .htm 例外
    - zip 類（zip / ods / xlsx / docx / kmz）：開頭必須是 zip 簽章 PK\\x03\\x04
    - kml / xml / gml：開頭必須是 <?xml 或 <kml（KML 要再含 <kml 標籤）
    - json / geojson：必須能解析成 JSON
    """
    ext = os.path.splitext(file_name)[1].lower()
    head = _head(content)

    def fail(reason: str) -> None:
        snippet = content[:200].decode("utf-8", errors="replace").replace("\n", " ")
        raise InvalidContentError(f"{file_name}: {reason}，不寫入（開頭：{snippet!r}）")

    if not content:
        fail("內容為空")
    if ext not in {".html", ".htm"} and head.lower().startswith((b"<!doctype html", b"<html")):
        fail("內容是 HTML，多半是來源網站的錯誤頁或封鎖頁")
    if ext in ZIP_EXTENSIONS and not content.startswith(ZIP_SIGNATURE):
        fail("不是 zip 格式")
    if ext in XML_EXTENSIONS:
        if not head.startswith((b"<?xml", b"<kml")):
            fail("不是 XML 格式")
        if ext == ".kml" and b"<kml" not in content[: _HEAD_BYTES * 4]:
            fail("找不到 <kml> 標籤")
    if ext in JSON_EXTENSIONS:
        try:
            json.loads(content.decode("utf-8-sig"))
        except (UnicodeDecodeError, ValueError) as e:
            fail(f"不是合法的 JSON（{e}）")


@dataclass
class VolumeSink:
    catalog: str
    schema: str
    volume: str
    task_name: str
    written: list[WriteResult] = field(default_factory=list)

    @property
    def base_dir(self) -> str:
        return volume_path(self.catalog, self.schema, self.volume, self.task_name)

    def path_for(self, file_name: str) -> str:
        return os.path.join(self.base_dir, file_name)

    def exists(self, file_name: str) -> bool:
        return os.path.exists(self.path_for(file_name))

    def write(self, file_name: str, content: bytes | str, *, encoding: str = "utf-8") -> str:
        """寫入檔案（同名直接覆蓋），回傳完整路徑。str 會依 encoding 編碼後寫入。

        寫入前先 validate_content，檢查不過就拋 InvalidContentError，既有檔案不會被覆蓋。
        """
        if isinstance(content, str):
            content = content.encode(encoding)
        validate_content(file_name, content)
        result = write_bytes(self.path_for(file_name), content, overwrite=True)
        self.written.append(result)
        print(f"* {'overwrote' if result.overwritten else 'saved'} {result.size:,} bytes -> {result.path}")
        return result.path
