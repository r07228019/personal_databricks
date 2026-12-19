"""TDX 軌道路網實體路線圖資（各營運業者的路線，合併成一個 GeoJSON）。

呼叫的 API 與代入的 key 寫在 crawler-config.jsonl；下載、重試、合併與寫檔邏輯見 giscovery_crawler/tdx.py。
"""

from giscovery_crawler.tdx import main  # noqa: F401
