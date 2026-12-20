# giscovery

從原本 AWS 版（Lambda + Glue）爬蟲專案移植的地理資料爬蟲專案：爬蟲下載 → ETL / 複製 → 地理標準化（GeoParquet），資料放在 `gis.giscovery` 的 Volume，並以地圖 App 呈現。共用的部署、本機開發方式見[根目錄 README](../../README.md)。

## Job

| 類別 | Job | 內容 |
|---|---|---|
| giscovery | `<task_name>` × 21（如 `cathayATM`、`railStation`） | 21 支爬蟲，各自排程、各自一個 job，下載檔案到 UC Volume：13 支從原本 AWS 版爬蟲專案移植，8 支是 TDX 交通圖資（見「TDX 交通圖資」） |
| giscovery | `crawlerEtl` | 爬蟲的後處理（移植自原本的 glue-trigger Lambda 與 Glue job），每支爬蟲 job 爬完後觸發，可多個 run 並行：`to_etl=true` 做 ETL，其餘原封不動複製到 etldestined |
| giscovery | `geoNormalize` | 地理標準化層：crawlerEtl 完成後觸發，用 [RustGIS](https://github.com/opengeos/RustGIS) 把 etldestined 的地理資料轉成 EPSG:4326 GeoParquet 到 geoready；只有地址的資料以 Google Geocoding 轉座標 |
| config | `updateGiscoveryConfig` | 把 jsonl 設定檔同步到 Delta table（取代原本的 DynamoDB），並建立執行紀錄表 `gis.log.giscovery_run_log`；無排程，GitHub Actions 部署完會自動執行，也可手動執行 |

Job 命名一律用 lowerCamelCase、不加專案前綴（爬蟲 job 直接沿用 `task_name`，例如 `CWB`）；專案與類型用 tags 區分：

| Tag | 值 |
|---|---|
| `project-name` | `giscovery` |
| `job-type` | `crawler` / `etl` / `geo` / `config` |
| `category`、`task_name` | 只有 giscovery 爬蟲有，來自 jsonl（如 `geo` / `medical`） |

## 目錄結構

```
projects/giscovery/
├── README.md
├── project.yml                  # giscovery 專用的 bundle variables（schema、Volume、log 表）
├── config/                      # 設定 jsonl（對應原本 DynamoDB 的設定表），由 updateGiscoveryConfig 同步到 Delta 設定表
│   ├── crawler-config.jsonl
│   ├── etl-config.jsonl
│   └── geo-config.jsonl
├── apps/giscovery_map/          # 地圖 App（見「地圖 App」）
│   ├── app.py                   # FastAPI：圖層 API 與前端
│   ├── map_layers.py            # 圖層設定、GeoParquet → GeoJSON、快取
│   ├── geosearch.py             # 地點 / 地址搜尋（代查 OSM Nominatim）
│   ├── layers.json              # 類別與圖層設定
│   ├── app.yaml / requirements.txt
│   └── static/                  # 前端（index.html、app.js、app.css、favicon）
├── jobs/                        # job 程式；notebook 所在目錄，Databricks 上會自動加進 sys.path
│   ├── run_crawler.py           # 21 個爬蟲 job 共用的 notebook 進入點（參數 task_name）
│   ├── run_etl.py               # crawlerEtl job 的 notebook（參數 task_name）
│   ├── run_geo.py               # geoNormalize job 的 notebook（參數 task_name）
│   ├── update_giscovery_config.py   # jsonl → Delta 設定表、建立 log 表的 notebook
│   ├── config_sync.py
│   ├── crawlers/<task_name>.py  # 各支爬蟲，介面 main(sink, params)
│   └── giscovery_crawler/       # 共用模組：config / sink / datagov / http / runner / schedule / etl / passthrough / geo / geocode / tdx
├── resources/
│   ├── crawler_etl.job.yml      # 共用的後處理 job（crawlerEtl：ETL 或複製）
│   ├── geo_normalize.job.yml    # 共用的地理標準化 job（geoNormalize）
│   ├── update_giscovery_config.job.yml
│   ├── giscovery_map.app.yml    # 地圖 App
│   └── crawlers/<task_name>.job.yml   # 21 個爬蟲 job，由 scripts/gen_crawler_jobs.py 產生，不要手改
├── scripts/gen_crawler_jobs.py  # 依 jsonl 產生 resources/crawlers/*.job.yml
└── tests/                       # pytest 單元測試
```

## 設定與資料流

```
projects/giscovery/config/crawler-config.jsonl
        │  updateGiscoveryConfig job（部署時自動執行，或手動執行）
        ▼
gis.giscovery.crawler_config（Delta；task_name / config_json / updated_at）
        │  run_crawler notebook 依 task_name 讀一行
        ▼
crawlers/<task_name>.py main(sink, params)
        │
        ▼
/Volumes/gis/giscovery/crawlersink/<task_name>/<檔案>
        │  爬蟲 job 的 etl task（Run Job）帶 task_name 觸發 crawlerEtl
        ▼
run_etl notebook 依 crawler_config 的 to_etl 分流
        ├─ to_etl=true：依 etl_config（gis.giscovery.etl_config）轉換
        └─ 其他：原封不動複製
        │
        ▼
/Volumes/gis/giscovery/etldestined/<task_name>/<同檔名>
        │  geo_config 有列的 task：geo task（Run Job）帶 task_name 觸發 geoNormalize
        ▼
/Volumes/gis/giscovery/geoready/<task_name>/<task_name>.parquet（EPSG:4326 GeoParquet）
```

- 設定表只有 `task_name`、`config_json`（整行 JSON 字串）、`updated_at` 三欄，不把 JSON 展開，因為 `etl_config` 的 nested key 含 `(`、`/` 等 Delta 不允許的字元。
- 檔名規則沿用原本 S3 的 key：多數是 `<task_name>.<file_format>`；`soilLiquefaction` 是每個縣市一個 `liquefaction_<代碼>_<縣市>_<l|m|h>.json`；`CWB` 是 `<資料夾>_<原檔名>`。
- Volume 內同名檔案直接覆蓋（`common.storage.write_bytes`：先寫暫存檔、確認大小後 `os.replace`）。
- 爬蟲寫入前會先檢查內容（`giscovery_crawler/sink.py` 的 `validate_content`），不符就拋 `InvalidContentError`、job 失敗，既有檔案不會被覆蓋：所有檔案不可為空、開頭不可是 HTML；zip / ods 要有 zip 簽章；kml 要是含 `<kml>` 的 XML；json / geojson 要能解析。來源網站擋掉境外 IP 時常回 HTTP 200 的 HTML 錯誤頁（例如水利署防火牆的 Request Rejected），以前會被當成資料存下來。

## ETL 階段

取代原本 AWS 的「S3 `ObjectCreated` 事件 → glue-trigger Lambda（在 terraform-aws-infra repo）→ Glue job / 直接複製」。

- **觸發**：`gen_crawler_jobs.py` 替每支爬蟲 job 都產生一個 `etl` task，`crawl` 成功後以 `run_job_task` 觸發 `crawlerEtl`，只帶 `task_name`。
- **分流**：與 Lambda 相同，`crawler_config` 的 `to_etl` 為字串 `true`（不分大小寫）才做 ETL，目前有 5 支：`countyAvgHospitalizedDay`、`potentialWindField`（排程暫停中）、`renewableEnergyPlant`、`solarPowerGeneration`、`windPowerGeneration`；其餘 16 支走複製。
- **並行**：`crawlerEtl` 的 `max_concurrent_runs` 是 50（與原本 Glue job 相同），並開啟 queue，超過上限的 run 會排隊而不是被略過。
- **轉換**：`giscovery_crawler/etl.py`，依 `etl_config` 依序做 rename → drop → filter → cast，與 Glue 版本相同；`fillna` 在 Glue 版本被註解掉、沒有生效，這裡也不做。
- **與 Glue 版本的差異**：
  - 讀檔預設 `multiLine=true`：Glue 版本沿用 Spark 預設的 `false`，引號內含換行的欄位會被拆成兩筆（例如 `renewableEnergyPlant` 的備註欄）；`load_file` 仍可覆寫。
  - 讀檔時依 `crawler_config` 的 `file_encoding` 解碼。Spark 4 的 CSV 不支援 `big5`，會先轉成 UTF-8 暫存檔（放在輸出目錄，跑完即刪）再讀。
  - serverless 是 Spark 4（ANSI 模式預設開啟），`cast_columns` 與 `>` 比較改用 `try_cast`，維持 Glue（Spark 3.3）「轉不過就是 null」的行為。
  - 看不懂的 `filter_conditions` 會直接拋錯，Glue 版本則默默略過。
  - 輸出改用 pandas 寫單一 UTF-8 CSV，不再走 `coalesce(1)` → 改名 part 檔的流程。
- **複製（`to_etl` 不是 `true`）**：`giscovery_crawler/passthrough.py`，把 crawlersink 的 `<task_name>/` 第一層的檔案原封不動複製到 etldestined 的同一路徑，對應 Lambda 的 `copy_object`。Lambda 是每個 S3 事件複製一個檔；這裡是爬完後處理整個目錄，只複製目的端沒有、大小不同或來源較新的檔，所以爬蟲沒重新下載的檔（例如 `CWB` 已存在的檔）不會重複複製。目的端多出來的檔不會刪除，與 Lambda 相同。
- **手動執行**：`databricks bundle run crawlerEtl -t prod -p personal --params task_name=windPowerGeneration`。

## 地理標準化（geoNormalize）

Databricks 版新增的階段，原本 AWS 沒有。把各種格式的地理資料統一成 **EPSG:4326 的 GeoParquet**（WKB 幾何欄 `geometry` + `bbox`，GeoParquet 1.1），之後 Databricks SQL 的 `ST_*` 函式、GeoPandas、RustGIS 桌面版都讀同一份。

- **設定**：`projects/giscovery/config/geo-config.jsonl` → `gis.giscovery.geo_config`（由 `updateGiscoveryConfig` 同步）。有列的 task，`gen_crawler_jobs.py` 才會在爬蟲 job 加 `geo` task（`etl` 成功後以 `run_job_task` 觸發 `geoNormalize`）。
- **讀檔方式（`reader`）**，實作在 `giscovery_crawler/geo.py`：

  | reader | task | 說明 |
  |---|---|---|
  | `vector` | `debrisCoverage`、`debrisStream`、`geoSensitiveArea`、`historicalTyphoonFloodArea`、8 支 TDX 交通圖資 | RustGIS 直接讀 Shapefile zip / KML / GeoJSON 並重投影；`crs` 可覆蓋或補上 `.prj` |
  | `json_points` | `cathayATM` | 依縣市分組的 JSON，`Latitude` / `Longitude` 轉點位，`Type` 展開成 `Type_<欄位>` |
  | `geocode` | `renewableEnergyPlant`、`medicalInstituteInfo` | 只有地址，經 Google Geocoding 轉成點位 |

- **輸出**：`/Volumes/gis/giscovery/geoready/<task_name>/<task_name>.parquet`；一個檔有多個圖層時（KML 同時有面與點）是 `<task_name>_<圖層>.parquet`，例如 `historicalTyphoonFloodArea_polygons.parquet`。這次沒產出的舊 parquet 會刪除。`geoready` Volume 不存在時會自動建立。
- **一個圖層只能有一種幾何**（點、線、面；`Multi*` 與單一幾何算同一種）：RustGIS 會把 KML 依幾何拆成多個圖層，但 GeoJSON 裡點線混合時不會拆。所以每個圖層先寫到暫存目錄、檢查幾何類型（`check_single_geometry_family`），混合或含 `GeometryCollection` 就拋 `MixedGeometryError`、run 失敗，geoready 的既有檔案不會被覆蓋。點、線、面的資料要拆成不同 task。
- **資料本身的狀況**：
  - `geoSensitiveArea` 的 zip 沒有 `.prj`。座標值 x≈13.39M、y≈2.64M 是 Web Mercator，所以設 `"crs": "EPSG:3857"`，換算後落在台南。若照 EPSG:3826 解讀，會落在太平洋上。
  - `historicalTyphoonFloodArea` 的 KML 用了 `xsi:schemaLocation`，卻沒宣告 `xmlns:xsi`，RustGIS 0.8 會拒讀，所以先補上宣告再讀。
  - `debrisCoverage` 的 `Address` 有 34 筆不是合法 UTF-8（`.cpg` 寫 UTF-8），讀進來會變成 U+FFFD，RustGIS 會在 log 印出 notice。
- **Geocoding**（`giscovery_crawler/geocode.py`）：
  - 查詢限定台灣：帶 `components=country:TW`，Google 只回台灣境內的結果，查不到就記為 `ZERO_RESULTS`（`region=tw` 只是偏好，2026-12 曾把國字門牌「七十七號」的地址轉到內蒙古）。
  - 手動修正座標：直接 `UPDATE` 快取表裡該地址那一筆的 `lon` / `lat`，再重跑該 task 的 `geoNormalize` 或等下次排程。
  - API key 放在 secret scope `gis-scope` 的 `googlemaps-api-key`，由 job 參數 `secret_scope` / `secret_key` 指定。目前用的是 scope 而不是 UC secret，因為 `dbutils` 讀 UC secret 需要 serverless environment 4 以上。
  - 結果存在快取表 `gis.giscovery.geocode_cache`。快取只 append，同一個地址取最新一筆，查過的地址不會重查，`ZERO_RESULTS` 也算查過。
  - 每月（台北時間）最多呼叫 `geocode_monthly_limit` 次，預設 9,000；Google 每月免費額度是 10,000 次。超過的地址延後到下個月再查，這些列暫時不會出現在輸出。`medicalInstituteInfo` 約有 2.4 萬個不重複地址，大約要 3 個月才能補齊。
  - 限流：所有 worker 合計每秒最多 `geocode_max_qps` 次（預設 20）。遇到 `OVER_QUERY_LIMIT` 或 HTTP 429 會指數退避後重試同一個地址（最多 8 次），不會讓 run 失敗。限流錯誤不計費，也不寫進快取。
  - key 或帳戶層級的錯誤（`REQUEST_DENIED`、`OVER_DAILY_LIMIT` 等），或限流重試用完，會讓 run 失敗。失敗前已查到的結果仍會寫進快取。注意：serverless job 預設會自動重試失敗的 task，重試時一樣受每月上限保護。
- **環境**：serverless environment 3（Python 3.12，`rustgis` 需要 3.12 以上），相依 `rustgis==0.8.0`、`odfpy==1.4.1`（讀 ODS 用）。
- **手動執行**：`databricks bundle run geoNormalize -t prod -p personal --params task_name=cathayATM`。

## 執行紀錄（log 表）

crawl、etl（含 copy）、geo 三支 notebook 每次執行都會寫進 `gis.log.giscovery_run_log`（`common/run_log.py`）。

- **兩筆一組、只 append**：開始寫一筆 `status=RUNNING`，結束在 `finally` 再寫一筆 `SUCCEEDED` / `FAILED`；兩筆的 `run_key` 相同。多個 run 同時寫也不會有 Delta 衝突。被取消、逾時的 run 若來不及寫結束那筆，只會留下 RUNNING（來得及的話記成 FAILED）。
- **最新狀態**：`gis.log.v_giscovery_run_log_latest` 每個 `run_key` 只取一筆，有結束那筆就取結束那筆，並算出 `attempt`。
- **內容**：
  - Databricks 上下文：`job_id`、`job_name`、`job_run_id`、`task_run_id`、`trigger_type`；`attempt`（第幾次執行，含重試）只在 view 裡有值。
  - `pipeline_run_id`：觸發這批資料的爬蟲 job run id，同一批的 crawl / etl / geo 共用，用來串起整條資料流。
  - 時間：`started_at`、`ended_at`、`duration_sec`。
  - 資料量：`rows_in` / `rows_out`（ETL 前後筆數、geo 的輸入列數與輸出 feature 數），`files` 陣列記錄讀寫的每個檔（`role`：input / output / removed；`action`：read / written / overwritten / copied / unchanged / removed）。
  - `metrics`：各階段的計數，例如 crawl 的 `files_written`、copy 的 `files_copied` / `files_unchanged`、geo 的 `geocode_api_calls`、`geocode_cache_hits`、`geocode_deferred`、`geocode_rate_limited`、`rows_without_coordinates`。
  - 錯誤：`error_class`、`error_message`、`error_trace`（截斷）。
  - 追溯：`params`（job 參數，名稱含 secret / token / key 等的不記）、`code_version`（部署時的 git commit）、`notebook_path`。
- **上下文怎麼取得**：
  - `job_id`、`job_name`、`job_run_id`、`task_run_id`：notebook 執行時從 notebook context 的 `safeToJson()` 讀（`common/run_log.py` 的 `read_context_attributes`）。
  - `trigger_type`、`task_key`：再用 `job_run_id` 呼叫 Jobs API `get_run`（`fetch_job_run_context`，serverless 預裝的 `databricks-sdk`）。`trigger_type` 是 job run 的 [`trigger`](https://docs.databricks.com/api/workspace/jobs/getrun)：排程為 `PERIODIC`、手動為 `ONE_TIME`、`crawlerEtl` / `geoNormalize` 被爬蟲 job 觸發時為 `RUN_JOB_TASK`。不用 context 的 `jobTriggerType`，因為它不是 job 層級的值（2026-12-13 實測排程 run 也是 `manual`、重試為 `retry`）；在這之前寫入的紀錄仍是這些舊值。API 呼叫失敗時這兩欄記 NULL。
  - `attempt`：context 沒有，由 view 依同一個 job run、同一階段內的執行順序算出（表內為 NULL）。
  - `pipeline_run_id`：爬蟲 job 觸發 `crawlerEtl` / `geoNormalize` 時帶 `upstream_run_id: "{{job.run_id}}"`；爬蟲 job 本身用自己的 job run id。這段由 `gen_crawler_jobs.py` 產生，新增爬蟲不用另外處理。
  - 為什麼不用 job 參數帶上下文（2026-12-13 實測）：Run Job task 會把父 job 的參數傳給子 job 的同名參數，子 job 的 `{{job.id}}` 等會被父 job 的值蓋掉；task 層的 `base_parameters` 又[不能和 job 層參數並存](https://docs.databricks.com/aws/en/dev-tools/bundles/job-parameters)；serverless 上 context 的 `toJson()` / `tags()` 不在白名單，只有 `safeToJson()` 可用。
- **不會讓 job 失敗**：log 是輔助用途，寫入失敗或參數缺少都只印 warning、欄位記 NULL，不會蓋掉 job 本身的錯誤。
- **建表**：`updateGiscoveryConfig`（每次部署都會跑）建立 schema、表與 view；表已存在時只補上新版新增的欄位。表名由 `projects/giscovery/project.yml` 的 `giscovery_log_table` 變數決定。
- **限制**：notebook 根本沒執行到的情況（排隊中被取消、環境安裝失敗、notebook 開始前就逾時）不會有紀錄，要查 `system.lakeflow.job_task_run_timeline`。

常用查詢：

```sql
-- 最近 7 天每支 task 的執行結果
SELECT task_name, stage, mode, status, started_at, duration_sec, rows_in, rows_out, error_class
FROM gis.log.v_giscovery_run_log_latest
WHERE started_at >= current_timestamp() - INTERVAL 7 DAYS
ORDER BY started_at DESC;

-- 同一批資料的 crawl → etl → geo
SELECT stage, status, rows_in, rows_out, metrics, error_message
FROM gis.log.v_giscovery_run_log_latest
WHERE pipeline_run_id = <爬蟲 job run id>
ORDER BY started_at;
```

## TDX 交通圖資

8 支爬蟲從 [TDX 運輸資料流通服務](https://tdx.transportdata.tw/) 的 GIS 圖資 API（`$format=GEOJSON`，WGS84）下載，共用 `giscovery_crawler/tdx.py`；`crawlers/<task_name>.py` 只是 re-export 它的 `main()`，差異都寫在 `crawler-config.jsonl`。

| Job | 地圖圖層 | 幾何 | API（`/api/basic/V3/Map/...`） | 呼叫次數 | 筆數（2026-12） |
|---|---|---|---|---|---|
| `railStation` | 軌道車站 | 點 | `Rail/Network/Station/OperatorCode/{key}` | 9 個營運業者 | 536 |
| `railNetwork` | 軌道路網 | 線 | `Rail/Network/Line/OperatorCode/{key}`（實體路線） | 12 個營運業者 | 32 |
| `airport` | 機場 | 點 | `Air/Network/Airport` | 1 | 17 |
| `port` | 港口 | 點 | `Ferry/Network/Port` | 1 | 75 |
| `bikeNetwork` | 自行車道路網 | 線 | `Bike/Network/CityBike/City/{key}`（`tdx_format: json_wkt`） | 22 縣市 | 1,945 |
| `freewayNetwork` | 國道路網 | 線 | `Road/Network/RoadClass/0` | 1 | 6,015 |
| `expresswayNetwork` | 省道快速公路路網 | 線 | `Road/Network/RoadClass/1` | 1 | 3,067 |
| `provincialRoadNetwork` | 省道路網 | 線 | `Road/Network/RoadClass/3` | 1 | 49,284 |

- **設定欄位**：`download_url`（有 `{key}` 時依 `tdx_keys` 逐一代入）、`tdx_keys`、`tdx_key_field`（把 key 寫進屬性的欄位名，例如 `OperatorCode`、`CityCode`）、`tdx_format`（`geojson` 預設；`json_wkt` 見下）、`secret_scope`（預設 `gis-scope`）、`file_format` 固定 `geojson`、`to_etl` 為 `false`（原封不動複製）。
- **一律帶 `$top`**：道路路網等端點沒帶 `$top` 時，GeoJSON 回 HTTP 200 的空內容、JSON 回 `[]`；依道路名稱查的端點則回 `{"message": "必須宣告純量變數 \"@limit\"。"}`（TDX 後端 SQL 缺 `@limit`）。所以每次呼叫都帶 `$top=1000000`；回傳筆數達到上限時可能被截斷，直接失敗。
- **`json_wkt`（自行車道路網）**：TDX 的自行車道資料有些 `MULTILINESTRING` 混了只有一個點的線段（2026-12 有 13 縣市、39 筆），TDX 自己轉 GeoJSON 時會回 HTTP 500。所以改要 `$format=JSON`，由 `tdx.py` 把 `Geometry` 欄位的 WKT 轉成 GeoJSON，去掉單點線段（沒有長度、本來就畫不出來）並保留其他線段；整筆都沒有可用線段時略過，數量印在 log。
- **金鑰**：secret scope `gis-scope` 的 `tdx-client-id` / `tdx-client-secret`，以 Client Credentials 取 token（有效 24 小時，每個 run 只取一次）。
- **合併**：同一支 job 依序呼叫每個 key，把 TDX 包在 `properties.model` 的屬性攤平（巢狀欄位展開成 `<欄位>_<子欄位>`），全部成功才合併寫成一個 `<task_name>.geojson`；單一 key 沒資料只印警告，全部沒資料就失敗。
- **用量上限**（基礎會員，見 [訂閱收費](https://tdx.transportdata.tw/pricing)）：每把金鑰每分鐘 5 次，超過回 HTTP 429；每月 3 點，基礎服務 1,500 次或 150 MB 扣 1 點（兩者合併計算），用到 105% 會停權到月底。因此：
  - 每次呼叫（含取 token）至少間隔 13 秒。
  - TDX 的 job 共用一把金鑰，排程都在每月 5 日，台北時間 06:00 起每 15 分鐘一支，避免同時呼叫搶額度。
  - 429、5xx、逾時、連線錯誤等待 60 / 120 / 180 秒後重試，仍失敗就拋錯；其他非 200（401 / 403、點數用完等）不重試。
  - 回應不是 GeoJSON FeatureCollection（例如回 200 但內容是錯誤訊息）也視為失敗。
- **失敗時不動既有資料**：任何呼叫最終失敗都會在寫檔前拋錯，crawlersink 的既有檔案不變；crawl 失敗時 etl、geo task 不會執行，etldestined、geoready 也不變。
- TDX 不帶金鑰的呼叫會回 HTTP 401；在已登入 TDX 網站的瀏覽器裡測 API，會算進該帳號的用量。
- **回應太大時不會回錯誤**：一次取全部時，GeoJSON 可能回 HTTP 200 但內容是空的（JSON 格式則是 `[]`），或回 HTTP 500；查詢條件不對時也可能回 HTTP 200 的 `{"message": ...}`。程式只接受 GeoJSON FeatureCollection，這些情況都會失敗、不寫檔。
- **用量**：8 支全部跑一輪約 57 次呼叫、48 MB（省道路網就占 30 MB），約 0.35 點；每月一次在基礎會員的 3 點內。

## 排程

jsonl 的 `schedule` 欄位沿用 AWS EventBridge 的 6 欄位 cron（分 時 日 月 週 年），`projects/giscovery/scripts/gen_crawler_jobs.py` 會轉成 Databricks 的 Quartz cron（前面補秒），時區 `Asia/Taipei`。

改排程的流程：改 jsonl → `python projects/giscovery/scripts/gen_crawler_jobs.py` → commit 兩者。CI 會用 `--check` 確認 yml 與 jsonl 一致。

TDX 交通圖資是每月 5 日、彼此錯開 15 分鐘（原因見「TDX 交通圖資」），新增 TDX task 時也要錯開。

## 排程固定暫停的爬蟲

下列三支目前在 Databricks 上跑不起來，排程固定 `PAUSED`（`gen_crawler_jobs.py` 的 `PAUSED_TASKS`，不論 jsonl 怎麼寫），暫停原因也會寫進 job 的 description。workspace 在 AWS us-east-2，serverless 對外是美國 IP。

| Job | 原因 |
|---|---|
| `CWB` | 需連到中央氣象署內部的 SFTP，Databricks 連不到，因此無法實際執行。程式仍保留：帳密讀 secret scope `giscovery`（key：`cwb_sftp_hostname` / `cwb_sftp_username` / `cwb_sftp_password`） |
| `potentialWindField` | 下載來源 `www.moeaea.gov.tw` 對 Databricks 的連線回 HTTP 403，從台灣 IP 可正常下載 |
| `soilLiquefaction` | 目錄檔來源 `www.gsmma.gov.tw` 對 Databricks 的連線回 HTTP 403，從台灣 IP 可正常下載；另外 51 個 GeoJSON 在 `www.geologycloud.tw`，連續下載疑似會被限流（未證實） |

要恢復排程：先解決連線問題（例如改由台灣 IP 連線），再把該 task 從 `PAUSED_TASKS` 移除並重新產生 yml。

## 地圖 App（giscovery-map）

Databricks App `giscovery-map`（bundle resource `giscoveryMap`）：把 geoready 的 GeoParquet 圖層顯示在互動式底圖上。只有有 workspace 權限的人能開啟；網址見 `databricks apps get giscovery-map -p personal` 的 `url`，或 workspace 的 Compute → Apps。

- **介面**：頂部導覽列放品牌、地點搜尋、底圖選單與主題切換，左側固定圖層側欄（可收合；手機版改為地圖下方的抽屜），其餘是地圖；開啟屬性表格時固定在地圖下方。視覺採 Figma 設計提案 B「城市資料 Civic」：白底、深青綠主色，字型 Noto Sans TC（介面）、Space Grotesk（品牌字）、IBM Plex Mono（數字、座標），由 Google Fonts 載入。主題可選淺色（預設）、深色或跟隨系統（依作業系統的深淺色設定，切換後即時跟著變）；只改介面配色，底圖不變。
- **功能**：
  - 底圖可縮放、平移，可切換 OpenStreetMap 標準圖（預設）、OpenFreeMap（向量）、魯地圖（登山地形圖）、臺灣通用電子地圖、正射影像（國土測繪中心）；選過的底圖會記在瀏覽器，下次開啟沿用。
    - 魯地圖用官方線上圖磚 `tiles.rudymap.tw`（[使用規則](https://rudymap.tw/developers)），圖磚只有縮放層級 7–18：地圖縮小到 6 以下改顯示 OpenStreetMap，放大超過圖磚最大層級則沿用 18 層的圖放大。圖面風格授權為 CC BY-NC-SA 3.0，不可商用；服務沒有 SLA。
  - 地點 / 地址搜尋（頂部搜尋框，結果以下拉清單顯示在地圖上，點地圖會收起、點回搜尋框再展開）：輸入地名或地址按 Enter，後端代查 OSM [Nominatim](https://nominatim.org/)，不限國家、結果用當地語言的名稱；地圖移到第一筆結果並放紅色標記，清單可點選其他結果，清空搜尋框會移除標記。
    - 依 [Nominatim 使用政策](https://operations.osmfoundation.org/policies/nominatim/)：只在按 Enter 時查（政策禁止邊打邊提示）、所有使用者合計每秒最多 1 次、帶可辨識 app 的 User-Agent、結果在記憶體快取 24 小時（最多 500 筆，含查無結果），並標示 OSM 出處。
    - 台灣門牌地址連寫（例如「臺北市信義區市府路1號」）Nominatim 查不到，後端會先改寫成「臺北市, 信義區, 市府路 1 號」再查；郵遞區號、村里鄰、「號之 N」與樓層會略過。門牌查不查得到取決於 OSM 有沒有這筆門牌資料。
  - 指北針（右上，點擊回正北）、比例尺與游標所在位置的 WGS84 經緯度（左下）、全螢幕、定位到我的位置。
  - 圖層側欄依類別（金融、災害、醫療、能源、交通）分組，類別用開關、圖層用勾選框控制顯示（類別關閉時整組隱藏，圖層各自的勾選會保留）；側欄標題與各類別標示已開啟／總圖層數；類別可點左側箭頭收合（只收合清單，不影響圖層顯示）；每個圖層顯示圖徵數、geoready 檔案更新時間。
  - 圖層順序：拖曳右側把手調整，類別內的圖層可拖、類別之間可整組拖（鍵盤：把手上按上下鍵）；拖曳時項目跟著游標移動、其他項目滑動讓位（系統開啟「減少動態效果」時改為直接換位）；側欄越上面的圖層畫在越上層，圖例同順序。預設依 `layers.json` 的類別順序，類別內點在線上、線在面上。
  - 圖層選單：對圖層按右鍵（觸控長按、鍵盤用選單鍵或 Shift+F10）有「縮放至此圖層」、「平移至此圖層」（移到圖層範圍中心、縮放不變）、「顯示屬性表格」、「重設圖層順序」；縮放、平移會順便開啟該圖層，開屬性表格只載入資料、不改圖層開關。
  - 屬性表格：一次顯示一個圖層，固定在地圖下方、寬度與地圖同寬，拖曳上緣調整高度（鍵盤：上下鍵；地圖至少保留 160 px），比例尺、座標與圖例跟著上移；手機版開啟時取代底部的圖層抽屜，關閉後恢復。只渲染畫面內的列（虛擬捲動），上萬筆的圖層也順；點欄位標題依序遞增、遞減、恢復原順序排序（空值排最後）；點一列會在地圖上高亮並移到該圖徵（圖層關閉時只移動地圖、看不到高亮），在地圖點選圖徵時表格也會捲到並標示對應列。
  - 點選圖徵跳出屬性 pop-up（顯示所有非空欄位，同一處重疊時最多列 5 筆）並高亮；ATM、醫事機構這類大量點位會叢集，點叢集放大。
  - 圖例只列目前顯示的圖層；地圖位置記在網址 hash（可分享），底圖、主題、圖層開關、類別收合狀態、圖層順序與屬性表格高度記在瀏覽器（重新整理後保留）。
- **架構**：FastAPI（`app.py`）提供圖層與搜尋 API（`/api/catalog`、`/api/layers/{id}`、`/api/search`）；讀 geoready 的 GeoParquet，轉成 GeoJSON（座標取到小數 6 位、約 0.1 m）並 gzip 後快取在記憶體；每 5 分鐘（`LAYER_RECHECK_SECONDS`）才檢查一次檔案的 last_modified，有變才重讀，所以每天爬蟲更新後最晚 5 分鐘就會看到新資料。前端是 `static/` 的 MapLibre GL JS 6（從 unpkg 載入，版本固定），不需要建置；`app.js` 為主程式，拖曳排序（`sortable.js`）、圖層選單（`context-menu.js`）、屬性表格（`attribute-table.js`）各自是 ES module。
- **圖層設定**：`apps/giscovery_map/layers.json` 定義類別與圖層（標題、geoready 內的檔案、顏色、是否叢集、預設是否顯示、要隱藏的欄位、備註、`min_zoom`）。
- **大圖層放大才載入（`min_zoom`）**：設了 `min_zoom` 的圖層，地圖縮放層級低於它時不畫、也不下載資料（勾選了也一樣），放大到該層級才下載（只下載一次）；側欄顯示「放大至第 N 級以上才顯示」、圖例變淡。「縮放至此圖層」會放大到 `min_zoom`（目前畫面在圖層範圍內就原地放大，否則移到範圍中心）。開屬性表格仍會下載全部資料。目前只有省道路網設 9.5（約 5 萬段，前端 GeoJSON 23.6 MB、gzip 後 2.9 MB）。geoNormalize 新增圖層時要在這裡加一筆；測試會檢查 `geo-config.jsonl` 的每個 task 都有對應的圖層。
- **權限**：app 以自己的 service principal 執行，bundle 宣告了 `gis.giscovery.geoready` 的 `READ_VOLUME`（部署時自動授權），`app.yaml` 把 Volume 名稱注入環境變數 `GEOREADY_VOLUME`。
- **部署**：`bundle deploy` 只會把程式上傳到 workspace，執行中的 app 仍跑舊版；GitHub Actions 在部署最後執行 `databricks bundle run giscoveryMap`，用新程式建立新的 app deployment。`lifecycle.started: true` 只保證 app 是啟動狀態（第一次建立時不會停著）。本機部署時同樣要在 `bundle deploy` 後執行 `bundle run giscoveryMap`。
- **Geocode 圖層**：醫事機構、再生能源電廠的座標來自 Google Geocoding API，依 Google Maps Platform 條款不應顯示在非 Google 地圖上；目前依個人使用的決定照常顯示，並在圖層旁註明來源。
- **本機開發**（在 app 目錄執行，需要 `requirements.txt` 的套件）：

  ```bash
  cd projects/giscovery/apps/giscovery_map
  # 讀本機目錄（結構同 geoready，可先用 databricks fs cp -r 下載）
  GEOREADY_LOCAL_DIR=/path/to/geoready python app.py
  # 或直接讀 Volume（使用 ~/.databrickscfg 的 personal profile）
  DATABRICKS_CONFIG_PROFILE=personal GEOREADY_VOLUME=gis.giscovery.geoready python app.py
  # 開 http://localhost:8000
  ```

## 新增一支爬蟲

1. 在 `projects/giscovery/config/crawler-config.jsonl` 加一行（至少要有 `task_name`、`category`）。
2. 新增 `projects/giscovery/jobs/crawlers/<task_name>.py`，實作 `main(sink, params) -> list[str]`：
   - `params` 是 jsonl 那一行的 dict。
   - `sink.write(file_name, content)` 寫檔（`bytes` 或 `str`），回傳完整路徑；寫入前會依副檔名檢查內容（見「設定與資料流」）。
   - 需要密碼時改成 `main(sink, params, secrets)`，`secrets(scope, key)` 對應 `dbutils.secrets.get`。
   - data.gov.tw 的搜尋用 `giscovery_crawler.datagov`，HTTP 用 `giscovery_crawler.http`。
   - TDX GIS 圖資不用另寫程式：`from giscovery_crawler.tdx import main`，API 與 key 寫在 jsonl（見「TDX 交通圖資」）。
3. `python projects/giscovery/scripts/gen_crawler_jobs.py` 產生 job yml。
4. 需要 ETL 時：jsonl 設 `"to_etl": "true"`，並在 `etl-config.jsonl` 加同一個 `task_name` 的轉換設定；否則爬完的檔會原封不動複製到 etldestined。
5. 需要轉成 GeoParquet 時：在 `geo-config.jsonl` 加一行（`task_name` + `reader`），再重新產生 job yml；並在 `apps/giscovery_map/layers.json` 加對應的圖層，地圖 App 才會顯示。
6. 經 GitHub Actions 部署時會自動跑 `updateGiscoveryConfig`；本機部署則要先手動跑一次，再跑新 job。
