# personal_databricks

個人 Databricks workspace 的 job 集合，以 Databricks Asset Bundle（DAB）管理、GitHub Actions 部署。

目前有五類 job：

| 類別 | Job | 內容 |
|---|---|---|
| cwa | `dailyCWATemperatureMap` | 每天 18:00（台北）抓中央氣象署當天 13:00 的溫度分布圖到 UC Volume |
| giscovery | `<task_name>` × 13（如 `cathayATM`、`debrisCoverage`） | 從 [app-aws-crawler](https://dev.azure.com/cfhclouddevops/D.tech-GIS2.0/_git/app-aws-crawler) 移植的 13 支爬蟲，各自排程、各自一個 job，下載檔案到 UC Volume |
| giscovery | `crawlerEtl` | 爬蟲的後處理（移植自原本的 glue-trigger Lambda 與 Glue job），每支爬蟲 job 爬完後觸發，可多個 run 並行：`to_etl=true` 做 ETL，其餘原封不動複製到 etldestined |
| giscovery | `geoNormalize` | 地理標準化層：crawlerEtl 完成後觸發，用 [RustGIS](https://github.com/opengeos/RustGIS) 把 etldestined 的地理資料轉成 EPSG:4326 GeoParquet 到 geoready；只有地址的資料以 Google Geocoding 轉座標 |
| config | `updateGiscoveryConfig` | 把 jsonl 設定檔同步到 Delta table（取代原本的 DynamoDB），並建立執行紀錄表 `gis.log.giscovery_run_log`；無排程，GitHub Actions 部署完會自動執行，也可手動執行 |

Job 命名一律用 lowerCamelCase、不加專案前綴（爬蟲 job 直接沿用 `task_name`，例如 `CWB`）；專案與類型用 tags 區分：

| Tag | 值 |
|---|---|
| `project-name` | `giscovery` / `cwa` |
| `job-type` | `crawler` / `etl` / `geo` / `config` |
| `category`、`task_name` | 只有 giscovery 爬蟲有，來自 jsonl（如 `geo` / `medical`） |

## 目錄結構

```
.
├── databricks.yml                  # bundle 定義（target: prod）
├── resources/
│   ├── daily_cwa_temperature_map.job.yml
│   ├── crawler_etl.job.yml          # 共用的後處理 job（crawlerEtl：ETL 或複製）
│   ├── geo_normalize.job.yml        # 共用的地理標準化 job（geoNormalize）
│   ├── update_giscovery_config.job.yml
│   └── giscovery/<task_name>.job.yml   # 13 個爬蟲 job，由 scripts/gen_crawler_jobs.py 產生
├── common/                          # 跨 job 共用模組（config 讀取、HTTP 重試、Volume 寫檔、執行紀錄 run_log）
├── src/jobs/
│   ├── test/DailyCWATemperatureMap/ # CWA 溫度圖 job（notebook + config.json + 專屬套件；catalog 由 job 參數傳入）
│   ├── giscovery/
│   │   ├── run_crawler.py           # 13 個爬蟲 job 共用的 notebook 進入點（參數 task_name）
│   │   ├── run_etl.py               # crawlerEtl job 的 notebook（參數 task_name）
│   │   ├── run_geo.py               # geoNormalize job 的 notebook（參數 task_name）
│   │   ├── crawlers/<task_name>.py  # 各支爬蟲，介面 main(sink, params)
│   │   └── giscovery_crawler/       # 共用模組：config / sink / datagov / http / runner / schedule / etl / passthrough / geo / geocode
│   └── config/
│       ├── update_giscovery_config.py   # jsonl → Delta table 的 notebook
│       ├── config_sync.py
│       └── data/*.jsonl             # 設定檔（沿用原 DynamoDB 的檔名）
├── scripts/gen_crawler_jobs.py      # 依 jsonl 產生 resources/giscovery/*.job.yml
├── tests/                           # pytest 單元測試
└── .github/workflows/deploy.yml     # push main → 測試 → bundle deploy → 同步設定表
```

## giscovery 爬蟲

### 設定與資料流

```
src/jobs/config/data/cfh-gis20-ddb-crawler-config.jsonl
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
- 爬蟲寫入前會先檢查內容（`giscovery_crawler/sink.py` 的 `validate_content`），不符就拋 `InvalidContentError`、job 失敗，既有檔案不會被覆蓋：所有檔案不可為空、開頭不可是 HTML；zip / ods 要有 zip 簽章；kml 要是含 `<kml>` 的 XML；json 要能解析。來源網站擋掉境外 IP 時常回 HTTP 200 的 HTML 錯誤頁（例如水利署防火牆的 Request Rejected），以前會被當成資料存下來。

### ETL 階段

取代原本 AWS 的「S3 `ObjectCreated` 事件 → glue-trigger Lambda（在 terraform-aws-infra repo）→ Glue job / 直接複製」。

- **觸發**：`gen_crawler_jobs.py` 替每支爬蟲 job 都產生一個 `etl` task，`crawl` 成功後以 `run_job_task` 觸發 `crawlerEtl`，只帶 `task_name`。
- **分流**：與 Lambda 相同，`crawler_config` 的 `to_etl` 為字串 `true`（不分大小寫）才做 ETL，目前有 5 支：`countyAvgHospitalizedDay`、`potentialWindField`（排程暫停中）、`renewableEnergyPlant`、`solarPowerGeneration`、`windPowerGeneration`；其餘 8 支走複製。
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

### 地理標準化（geoNormalize）

Databricks 版新增的階段，原本 AWS 沒有。把各種格式的地理資料統一成 **EPSG:4326 的 GeoParquet**（WKB 幾何欄 `geometry` + `bbox`，GeoParquet 1.1），之後 Databricks SQL 的 `ST_*` 函式、GeoPandas、RustGIS 桌面版都讀同一份。

- **設定**：`src/jobs/config/data/cfh-gis20-geo-config.jsonl` → `gis.giscovery.geo_config`（由 `updateGiscoveryConfig` 同步）。有列的 task，`gen_crawler_jobs.py` 才會在爬蟲 job 加 `geo` task（`etl` 成功後以 `run_job_task` 觸發 `geoNormalize`）。
- **讀檔方式（`reader`）**，實作在 `giscovery_crawler/geo.py`：

  | reader | task | 說明 |
  |---|---|---|
  | `vector` | `debrisCoverage`、`debrisStream`、`geoSensitiveArea`、`historicalTyphoonFloodArea` | RustGIS 直接讀 Shapefile zip / KML 並重投影；`crs` 可覆蓋或補上 `.prj` |
  | `json_points` | `cathayATM` | 依縣市分組的 JSON，`Latitude` / `Longitude` 轉點位，`Type` 展開成 `Type_<欄位>` |
  | `geocode` | `renewableEnergyPlant`、`medicalInstituteInfo` | 只有地址，經 Google Geocoding 轉成點位 |

- **輸出**：`/Volumes/gis/giscovery/geoready/<task_name>/<task_name>.parquet`；一個檔有多個圖層時（KML 同時有面與點）是 `<task_name>_<圖層>.parquet`，例如 `historicalTyphoonFloodArea_polygons.parquet`。這次沒產出的舊 parquet 會刪除。`geoready` Volume 不存在時會自動建立。
- **資料本身的狀況**：
  - `geoSensitiveArea` 的 zip 沒有 `.prj`。座標值 x≈13.39M、y≈2.64M 是 Web Mercator，所以設 `"crs": "EPSG:3857"`，換算後落在台南。若照 EPSG:3826 解讀，會落在太平洋上。
  - `historicalTyphoonFloodArea` 的 KML 用了 `xsi:schemaLocation`，卻沒宣告 `xmlns:xsi`，RustGIS 0.8 會拒讀，所以先補上宣告再讀。
  - `debrisCoverage` 的 `Address` 有 34 筆不是合法 UTF-8（`.cpg` 寫 UTF-8），讀進來會變成 U+FFFD，RustGIS 會在 log 印出 notice。
- **Geocoding**（`giscovery_crawler/geocode.py`）：
  - API key 放在 secret scope `gis-scope` 的 `googlemaps-api-key`，由 job 參數 `secret_scope` / `secret_key` 指定。目前用的是 scope 而不是 UC secret，因為 `dbutils` 讀 UC secret 需要 serverless environment 4 以上。
  - 結果存在快取表 `gis.giscovery.geocode_cache`。快取只 append，同一個地址取最新一筆，查過的地址不會重查，`ZERO_RESULTS` 也算查過。
  - 每月（台北時間）最多呼叫 `geocode_monthly_limit` 次，預設 9,000；Google 每月免費額度是 10,000 次。超過的地址延後到下個月再查，這些列暫時不會出現在輸出。`medicalInstituteInfo` 約有 2.4 萬個不重複地址，大約要 3 個月才能補齊。
  - 限流：所有 worker 合計每秒最多 `geocode_max_qps` 次（預設 20）。遇到 `OVER_QUERY_LIMIT` 或 HTTP 429 會指數退避後重試同一個地址（最多 8 次），不會讓 run 失敗。限流錯誤不計費，也不寫進快取。
  - key 或帳戶層級的錯誤（`REQUEST_DENIED`、`OVER_DAILY_LIMIT` 等），或限流重試用完，會讓 run 失敗。失敗前已查到的結果仍會寫進快取。注意：serverless job 預設會自動重試失敗的 task，重試時一樣受每月上限保護。
- **環境**：serverless environment 3（Python 3.12，`rustgis` 需要 3.12 以上），相依 `rustgis==0.8.0`、`odfpy==1.4.1`（讀 ODS 用）。
- **手動執行**：`databricks bundle run geoNormalize -t prod -p personal --params task_name=cathayATM`。

### 執行紀錄（log 表）

crawl、etl（含 copy）、geo 三支 notebook 每次執行都會寫進 `gis.log.giscovery_run_log`（`common/run_log.py`），`dailyCWATemperatureMap` 不在範圍內。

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
- **建表**：`updateGiscoveryConfig`（每次部署都會跑）建立 schema、表與 view；表已存在時只補上新版新增的欄位。表名由 `databricks.yml` 的 `giscovery_log_table` 變數決定。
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

### 排程

jsonl 的 `schedule` 欄位沿用 AWS EventBridge 的 6 欄位 cron（分 時 日 月 週 年），`scripts/gen_crawler_jobs.py` 會轉成 Databricks 的 Quartz cron（前面補秒），時區 `Asia/Taipei`。

改排程的流程：改 jsonl → `python scripts/gen_crawler_jobs.py` → commit 兩者。CI 會用 `--check` 確認 yml 與 jsonl 一致。

### 排程固定暫停的爬蟲

下列三支目前在 Databricks 上跑不起來，排程固定 `PAUSED`（`gen_crawler_jobs.py` 的 `PAUSED_TASKS`，不論 jsonl 怎麼寫），暫停原因也會寫進 job 的 description。workspace 在 AWS us-east-2，serverless 對外是美國 IP。

| Job | 原因 |
|---|---|
| `CWB` | 需連到中央氣象署內部的 SFTP，Databricks 連不到，因此無法實際執行。程式仍保留：帳密讀 secret scope `giscovery`（key：`cwb_sftp_hostname` / `cwb_sftp_username` / `cwb_sftp_password`） |
| `potentialWindField` | 下載來源 `www.moeaea.gov.tw` 對 Databricks 的連線回 HTTP 403，從台灣 IP 可正常下載 |
| `soilLiquefaction` | 目錄檔來源 `www.gsmma.gov.tw` 對 Databricks 的連線回 HTTP 403，從台灣 IP 可正常下載；另外 51 個 GeoJSON 在 `www.geologycloud.tw`，連續下載疑似會被限流（未證實） |

要恢復排程：先解決連線問題（例如改由台灣 IP 連線），再把該 task 從 `PAUSED_TASKS` 移除並重新產生 yml。

### 新增一支爬蟲

1. 在 `src/jobs/config/data/cfh-gis20-ddb-crawler-config.jsonl` 加一行（至少要有 `task_name`、`category`）。
2. 新增 `src/jobs/giscovery/crawlers/<task_name>.py`，實作 `main(sink, params) -> list[str]`：
   - `params` 是 jsonl 那一行的 dict。
   - `sink.write(file_name, content)` 寫檔（`bytes` 或 `str`），回傳完整路徑；寫入前會依副檔名檢查內容（見「設定與資料流」）。
   - 需要密碼時改成 `main(sink, params, secrets)`，`secrets(scope, key)` 對應 `dbutils.secrets.get`。
   - data.gov.tw 的搜尋用 `giscovery_crawler.datagov`，HTTP 用 `giscovery_crawler.http`。
3. `python scripts/gen_crawler_jobs.py` 產生 job yml。
4. 需要 ETL 時：jsonl 設 `"to_etl": "true"`，並在 `cfh-gis20-ddb-etl-config.jsonl` 加同一個 `task_name` 的轉換設定；否則爬完的檔會原封不動複製到 etldestined。
5. 需要轉成 GeoParquet 時：在 `cfh-gis20-geo-config.jsonl` 加一行（`task_name` + `reader`），再重新產生 job yml。
6. 經 GitHub Actions 部署時會自動跑 `updateGiscoveryConfig`；本機部署則要先手動跑一次，再跑新 job。

## 本機開發

```bash
# 單元測試（不需要 Databricks）；套件清單與 .github/workflows/deploy.yml 的 test job 相同
# rustgis 需要 Python 3.12 以上；沒裝的話 RustGIS 相關測試會 skip
pip install pytest requests pandas beautifulsoup4 paramiko rustgis==0.8.0 pyarrow
pytest

# 驗證 / 部署 / 執行（profile 由 ~/.databrickscfg 決定）
databricks bundle validate -t prod -p personal
databricks bundle deploy   -t prod -p personal
databricks bundle run updateGiscoveryConfig -t prod -p personal
databricks bundle run cathayATM -t prod -p personal
```

`pytest.ini` 的 `pythonpath` 模擬 Databricks 上的 import 行為（repo 根目錄 + 各 job 目錄）；新增 job 目錄時記得加進去。

### notebook 如何 import `common`

bundle 部署的位置（`.bundle/personal_databricks/prod/files`）是一般 workspace 資料夾，不是 Git folder，Databricks 只會自動把 notebook 所在目錄加進 `sys.path`，不會加 repo 根目錄（[官方說明](https://docs.databricks.com/aws/en/files/workspace-modules)）。

所以凡是要 import `common` 的 notebook，都要有 job parameter `repo_root`（預設 `${workspace.file_path}`），並在第一個程式 cell 把它加進 `sys.path`；`repo_root` 空白時改由 notebook 位置往上推算。現有做法見 `run_crawler.py` 與 `daily_cwa_temperature_map.py`，新增 job 時比照辦理。

## 部署（GitHub Actions）

`.github/workflows/deploy.yml` 對應原本 Azure DevOps Classic Release「[Old] Lab Deploy」的流程：

| Release 步驟 | GitHub Actions |
|---|---|
| Python / Databricks CLI 環境確認 | `databricks/setup-cli` 固定 `DATABRICKS_CLI_VERSION` |
| Auth（SP 換 OAuth token 寫 `.databrickscfg`） | 改用 GitHub Secrets `DATABRICKS_HOST` / `DATABRICKS_TOKEN`（個人帳號 PAT），CLI 直接讀環境變數 |
| Substitute（sed 置換 `<CDL_*>` 佔位符） | 不需要：host 不寫在 `databricks.yml`，`run_as` 與通知信箱由 `${workspace.current_user}` 推得 |
| Validate / Deploy `--force-lock` | 相同 |
| Check Deploy（`workspace list`） | 相同，路徑改由 `bundle summary` 取得 |
| Clean up | 不需要（runner 用完即丟） |
| （新增）Sync Config | `bundle run updateGiscoveryConfig` 並等它跑完，把 jsonl 同步到 Delta 設定表；job 失敗、被取消或逾時，整個部署就算失敗 |

觸發條件：push 到 `main`（或手動 `workflow_dispatch`）。先跑 `test` job（`gen_crawler_jobs.py --check` + pytest），通過才 `deploy`；`deploy` 的最後一步是同步設定表，成功才算部署成功。

需要在 GitHub repo 設定的 secrets（Settings → Secrets and variables → Actions，environment `prod`）：

| Secret | 值 |
|---|---|
| `DATABRICKS_HOST` | workspace URL，例如 `https://dbc-xxxx.cloud.databricks.com` |
| `DATABRICKS_TOKEN` | 以部署者帳號建立的 personal access token |

部署後的 bundle 根目錄在 `/Workspace/Users/<user>/.bundle/personal_databricks/prod`，job 以部署者本人（`run_as`）執行。

## 參考

- [Databricks Asset Bundles](https://docs.databricks.com/aws/en/dev-tools/bundles/)
- [Bundle authentication](https://docs.databricks.com/aws/en/dev-tools/bundles/authentication)
- [Run a CI/CD workflow with a bundle and GitHub Actions](https://docs.databricks.com/aws/en/dev-tools/bundles/ci-cd-bundles)
- 原始爬蟲專案：[app-aws-crawler](https://dev.azure.com/cfhclouddevops/D.tech-GIS2.0/_git/app-aws-crawler)
