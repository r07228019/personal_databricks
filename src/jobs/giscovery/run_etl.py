# Databricks notebook source
# MAGIC %md
# MAGIC # run_etl
# MAGIC
# MAGIC giscovery 爬蟲的後處理，取代原本 AWS 的「S3 事件 → glue-trigger Lambda → Glue job / 直接複製」。
# MAGIC 每支爬蟲 job 爬完後以 Run Job task 觸發（只帶 `task_name`），也可以手動執行。
# MAGIC job 開啟並行（`max_concurrent_runs`），不同 task 可以同時跑。
# MAGIC
# MAGIC 依 crawler_config 的 `to_etl` 分兩種（與 Lambda 的判斷相同）：
# MAGIC - `to_etl=true`：讀 etl_config → 讀 crawlersink 的檔案 → 依 etl_config 轉換 →
# MAGIC   寫到 `/Volumes/<catalog>/<schema>/<output_volume>/<task_name>/<同檔名>`（同名直接覆蓋）。轉換規則見 `giscovery_crawler/etl.py`。
# MAGIC - 其他：把 crawlersink 的 `<task_name>/` 底下的檔案原封不動複製到 etldestined 的同一路徑，
# MAGIC   只複製目的端沒有或有變動的檔。見 `giscovery_crawler/passthrough.py`。
# MAGIC
# MAGIC 參數都由 job 定義傳入（`resources/crawler_etl.job.yml`），notebook 不設預設值，下表的預設是 job 端的值。
# MAGIC
# MAGIC | 參數 | 說明 |
# MAGIC |---|---|
# MAGIC | `task_name` | 必填，對應兩張設定表的 `task_name` |
# MAGIC | `input_path` | 輸入檔完整路徑；空白 = ETL 讀 `/Volumes/<catalog>/<schema>/<source_volume>/<task_name>/<task_name>.<file_format>`，複製則處理整個 `<task_name>/` 目錄 |
# MAGIC | `crawler_config_table` / `etl_config_table` | 設定表完整名稱，預設 `gis.giscovery.crawler_config` / `gis.giscovery.etl_config` |
# MAGIC | `catalog` / `schema` | 輸入與輸出 Volume 所在位置，預設 `gis` / `giscovery` |
# MAGIC | `source_volume` / `output_volume` | 預設 `crawlersink` / `etldestined` |
# MAGIC | `repo_root` | repo 根目錄（bundle 部署時為 `${workspace.file_path}`），用來 import `common` |
# MAGIC | `upstream_run_id` | 觸發這次執行的爬蟲 job run id（爬蟲 job 帶 `{{job.run_id}}`），寫進 log 表的 `pipeline_run_id`；手動執行留空 |
# MAGIC | `log_table` / `code_version` / `log_*` | 執行紀錄：log 表、部署的 git commit、job 範圍的 Databricks 上下文（task run id 等改從 notebook context 讀，見 `common/run_log.py`） |
# MAGIC
# MAGIC 每次執行會在 log 表寫兩筆（開始 RUNNING、結束 SUCCEEDED / FAILED），結束那筆含讀寫的檔案、筆數、指標與錯誤資訊。

# COMMAND ----------

import os
import sys

# Parameters come from the job definition (resources/*.yml); read them with dbutils.widgets.get only.

# A bundle deploys to a plain workspace folder, not a Git folder, so only the notebook directory is on
# sys.path. Add this directory (giscovery_crawler) and the repo root (common) explicitly.
_notebook_path = dbutils.notebook.entry_point.getDbutils().notebook().getContext().notebookPath().get()
_notebook_dir = "/Workspace" + os.path.dirname(_notebook_path)
_repo_root = dbutils.widgets.get("repo_root").strip() or os.path.abspath(os.path.join(_notebook_dir, "../../.."))
for _p in (_notebook_dir, _repo_root):
    if _p not in sys.path:
        sys.path.insert(0, _p)

# COMMAND ----------

from common.run_log import notebook_logger
from common.storage import volume_path, write_bytes
from giscovery_crawler.config import load_task_config
from giscovery_crawler.etl import apply_etl, build_read_options, spark_readable_input, to_csv_bytes_with_rows
from giscovery_crawler.passthrough import copy_task_files, list_source_files

JOB_PARAMS = [
    "task_name", "input_path", "crawler_config_table", "etl_config_table",
    "catalog", "schema", "source_volume", "output_volume", "upstream_run_id",
]
task_name = dbutils.widgets.get("task_name").strip()
run_log = notebook_logger(spark, dbutils, stage="etl", task_name=task_name or None, param_names=JOB_PARAMS).start()


def run_copy(input_path: str, source_dir: str, output_dir: str) -> str:
    """Copy the crawler output unchanged (Lambda copy_file); an explicit input_path copies just that file."""
    src_dir = os.path.dirname(input_path) if input_path else source_dir
    names = [os.path.basename(input_path)] if input_path else list_source_files(src_dir)
    copied = {os.path.basename(r.path) for r in copy_task_files(src_dir, output_dir, names)}
    for name in names:
        src, dst = os.path.join(src_dir, name), os.path.join(output_dir, name)
        run_log.add_file("input", src, size_bytes=os.path.getsize(src), action="read")
        run_log.add_file("output", dst, size_bytes=os.path.getsize(dst), action="copied" if name in copied else "unchanged")
    run_log.metric("files_copied", len(copied))
    run_log.metric("files_unchanged", len(names) - len(copied))
    print(f"* Done. {len(copied)} file(s) copied to {output_dir}")
    return output_dir


def run_transform(input_path: str, source_dir: str, output_dir: str, crawler_cfg: dict) -> str:
    etl_cfg = load_task_config(spark, dbutils.widgets.get("etl_config_table"), task_name)
    input_path = input_path or os.path.join(source_dir, f"{task_name}.{crawler_cfg['file_format']}")
    output_path = os.path.join(output_dir, os.path.basename(input_path))
    file_encoding = crawler_cfg.get("file_encoding")
    print(f"input={input_path} (encoding={file_encoding})\noutput={output_path}\netl_config={etl_cfg}")
    run_log.add_file("input", input_path, size_bytes=os.path.getsize(input_path), action="read")

    # Non-Spark charsets (e.g. big5) are transcoded to a temp UTF-8 file next to the output; it is removed on exit,
    # so the lazy DataFrame must be fully materialized inside the with block.
    with spark_readable_input(input_path, file_encoding, output_dir) as (read_path, spark_encoding):
        read_options = build_read_options(etl_cfg, spark_encoding)
        print(f"read_options={read_options}")
        df = spark.read.options(**read_options).csv(read_path)
        print(f"Read {read_path} done, columns={df.columns}")
        run_log.set(rows_in=df.count())
        content, rows_out = to_csv_bytes_with_rows(apply_etl(df, etl_cfg))

    result = write_bytes(output_path, content, overwrite=True)
    run_log.set(rows_out=rows_out)
    run_log.add_file("output", result.path, size_bytes=result.size, rows=rows_out,
                     action="overwritten" if result.overwritten else "written")
    print(f"* {'overwrote' if result.overwritten else 'saved'} {result.size:,} bytes ({rows_out:,} rows) -> {result.path}")
    return result.path

# COMMAND ----------

try:
    if not task_name:
        raise ValueError("task_name 不可為空")
    catalog = dbutils.widgets.get("catalog").strip()
    schema = dbutils.widgets.get("schema").strip()
    input_path = dbutils.widgets.get("input_path").strip()
    source_dir = volume_path(catalog, schema, dbutils.widgets.get("source_volume"), task_name)
    output_dir = volume_path(catalog, schema, dbutils.widgets.get("output_volume"), task_name)

    crawler_cfg = load_task_config(spark, dbutils.widgets.get("crawler_config_table"), task_name)
    # Same rule as the glue-trigger Lambda: only the string "true" (case-insensitive) runs ETL
    do_etl = str(crawler_cfg.get("to_etl", "false")).lower() == "true"
    run_log.set(mode="transform" if do_etl else "copy")
    print(f"task={task_name} to_etl={crawler_cfg.get('to_etl')!r} -> {'ETL' if do_etl else 'copy'}")
    if do_etl:
        exit_value = run_transform(input_path, source_dir, output_dir, crawler_cfg)
    else:
        exit_value = run_copy(input_path, source_dir, output_dir)
except BaseException as e:
    run_log.finish(e)
    raise

run_log.finish()
dbutils.notebook.exit(exit_value)
