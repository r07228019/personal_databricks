"""TDX 軌道車站圖資（各營運業者的車站點位，合併成一個 GeoJSON）。

呼叫的 API 與代入的 key 寫在 crawler-config.jsonl；下載、重試、合併與寫檔邏輯見 giscovery_crawler/tdx.py。
"""

from giscovery_crawler.tdx import main  # noqa: F401
