"""TDX 自行車道路網圖資（各縣市的自行車道，合併成一個 GeoJSON；用 JSON 格式下載再自行轉換 WKT，見 tdx.py 的 json_wkt）。

呼叫的 API 與代入的 key 寫在 crawler-config.jsonl；下載、重試、合併與寫檔邏輯見 giscovery_crawler/tdx.py。
"""

from giscovery_crawler.tdx import main  # noqa: F401
