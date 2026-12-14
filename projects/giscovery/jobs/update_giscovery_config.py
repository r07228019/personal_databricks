# Databricks notebook source
# MAGIC %md
# MAGIC # updateGiscoveryConfig
# MAGIC
# MAGIC 把專案 `config/` 底下的 jsonl 設定檔同步到 Delta table，取代原本 AWS 的 `update_dynamodb_table.py`
# MAGIC （建表 → 清空 → 逐行 put）。這裡用 overwrite 一次替換整張表，表不存在會自動建立。
# MAGIC
# MAGIC | jsonl | Delta table |
# MAGIC |---|---|
# MAGIC | `config/cfh-gis20-ddb-crawler-config.jsonl` | `<catalog>.<schema>.crawler_config` |
# MAGIC | `config/cfh-gis20-ddb-etl-config.jsonl` | `<catalog>.<schema>.etl_config` |
# MAGIC | `config/cfh-gis20-geo-config.jsonl` | `<catalog>.<schema>.geo_config`（地理標準化，Databricks 版新增） |
# MAGIC
# MAGIC 表結構：`task_name STRING`、`config_json STRING`（整行 JSON）、`updated_at TIMESTAMP`。
# MAGIC 不把 JSON 展開成欄位，因為 etl_config 的 nested key 含 `(`、`/` 等 Delta 不允許的字元。
# MAGIC
# MAGIC 參數都由 job 定義傳入（`projects/giscovery/resources/update_giscovery_config.job.yml`），notebook 不設預設值，下表的預設是 job 端的值。
# MAGIC
# MAGIC | 參數 | 說明 |
# MAGIC |---|---|
# MAGIC | `catalog` / `schema` | 目的地，預設 `gis` / `giscovery` |
# MAGIC | `data_dir` | jsonl 所在目錄，空白 = 專案的 `config/`（本 notebook 上一層的 `config/`） |
# MAGIC | `log_table` | 執行紀錄表，預設 `gis.log.giscovery_run_log`；這裡建立 schema、表與 view `v_giscovery_run_log_latest`（已存在則只補新版欄位） |
# MAGIC | `repo_root` | repo 根目錄（bundle 部署時為 `${workspace.file_path}`），用來 import `common` |

# COMMAND ----------

import os
import sys

# Parameters come from the job definition (projects/giscovery/resources/); read them with dbutils.widgets.get only.

# Add this directory (config_sync) and the repo root (common) to sys.path; a bundle deploy is not a Git folder.
_notebook_path = dbutils.notebook.entry_point.getDbutils().notebook().getContext().notebookPath().get()
_notebook_dir = "/Workspace" + os.path.dirname(_notebook_path)
_repo_root = dbutils.widgets.get("repo_root").strip() or os.path.abspath(os.path.join(_notebook_dir, "../../.."))
for _p in (_notebook_dir, _repo_root):
    if _p not in sys.path:
        sys.path.insert(0, _p)

# COMMAND ----------

from common.run_log import ensure_log_table, view_name
from config_sync import TABLE_FILES, load_jsonl_rows, write_config_table

catalog = dbutils.widgets.get("catalog").strip()
schema = dbutils.widgets.get("schema").strip()
data_dir = dbutils.widgets.get("data_dir").strip() or os.path.abspath(os.path.join(_notebook_dir, "..", "config"))

spark.sql(f"CREATE SCHEMA IF NOT EXISTS `{catalog}`.`{schema}`")

for table_name, file_name in TABLE_FILES.items():
    rows = load_jsonl_rows(os.path.join(data_dir, file_name))
    full_name = f"{catalog}.{schema}.{table_name}"
    write_config_table(spark, full_name, rows)
    print(f"* {full_name}: {len(rows)} row(s) written from {file_name}")

# COMMAND ----------

# Run log table for the crawler / ETL / geoNormalize notebooks (common/run_log.py); they only append to it
log_table = dbutils.widgets.get("log_table").strip()
ensure_log_table(spark, log_table)
print(f"* run log ready: {log_table} (latest-status view: {view_name(log_table)})")
