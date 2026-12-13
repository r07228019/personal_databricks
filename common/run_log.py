"""giscovery 執行紀錄（log 表）：每個 notebook task run 寫兩筆，開始一筆 RUNNING、結束一筆 SUCCEEDED / FAILED。

只用 append，不做 UPDATE / MERGE：多個 run 同時寫也不會有 Delta 寫入衝突。
被取消、逾時的 run 若來不及寫 END，只會留下 RUNNING 那筆（來得及的話記成 FAILED）；
v_<表名>_latest view 取每個 run_key 的最新一筆（有 END 就取 END）。

寫 log 是輔助用途，任何寫入錯誤只印 warning，不會讓 job 失敗，也不會蓋掉 job 本身的錯誤。
表與 view 由 updateGiscoveryConfig（每次部署都會跑）以 ensure_log_table 建立，logger 只負責 append。

Databricks 上下文分兩個來源，取不到的一律記為 NULL：
    - job 範圍（job_id / job_name / job_run_id / trigger_type）：job 層參數帶 dynamic value references
      （{{job.run_id}} 等），見 CONTEXT_PARAMS。task 層的 base_parameters 不能用：Databricks 不允許同一個
      job 同時有 job 層 parameters 與 task 層 base_parameters，而 {{task.*}} 又不能放在 job 層參數。
    - task 範圍（task_run_id / task_key / attempt）：執行時從 notebook context 的 tags 讀，見 read_notebook_tags。
      這些 tag 沒有正式文件，所以只做 best-effort。
"""

import json
import re
import traceback
import uuid
from collections.abc import Callable, Iterable
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any

# (column, Spark SQL type, comment). Append new columns at the end only: ensure_log_table adds missing ones.
LOG_COLUMNS: list[tuple[str, str, str]] = [
    ("event_id", "STRING", "每筆紀錄的唯一 id"),
    ("event_type", "STRING", "START（開始）或 END（結束）"),
    ("logged_at", "TIMESTAMP", "寫入這筆紀錄的時間"),
    ("run_key", "STRING", "同一次 task run 的 START / END 共用的 id"),
    ("project", "STRING", "專案，例如 giscovery"),
    ("stage", "STRING", "階段：crawl / etl / geo"),
    ("mode", "STRING", "階段內的處理方式：etl 為 transform / copy，geo 為 reader 名稱"),
    ("task_name", "STRING", "爬蟲 task 名稱（設定表的 task_name）"),
    ("pipeline_run_id", "BIGINT", "觸發這批資料的爬蟲 job run id，用來串起同一批的 crawl / etl / geo"),
    ("job_id", "BIGINT", "Databricks job id"),
    ("job_name", "STRING", "Databricks job 名稱"),
    ("job_run_id", "BIGINT", "Databricks job run id"),
    ("task_key", "STRING", "job 內的 task key"),
    ("task_run_id", "BIGINT", "Databricks task run id"),
    ("attempt", "INT", "這個 task 第幾次執行（含重試與 repair）"),
    ("trigger_type", "STRING", "觸發方式：periodic / one_time / run_job_task 等"),
    ("status", "STRING", "RUNNING / SUCCEEDED / FAILED"),
    ("started_at", "TIMESTAMP", "task 開始時間"),
    ("ended_at", "TIMESTAMP", "task 結束時間（START 為 NULL）"),
    ("duration_sec", "DOUBLE", "執行秒數（START 為 NULL）"),
    ("rows_in", "BIGINT", "讀進的筆數（有意義時才填）"),
    ("rows_out", "BIGINT", "寫出的筆數（有意義時才填）"),
    (
        "files",
        "ARRAY<STRUCT<role: STRING, path: STRING, size_bytes: BIGINT, rows: BIGINT, action: STRING>>",
        "讀寫的檔案：role 為 input / output / removed，action 為 read / written / overwritten / copied / unchanged / removed",
    ),
    ("metrics", "MAP<STRING, BIGINT>", "各階段的計數指標，例如 geocode_api_calls"),
    ("error_class", "STRING", "錯誤類別，例如 ReadTimeout"),
    ("error_message", "STRING", "錯誤訊息（截斷）"),
    ("error_trace", "STRING", "錯誤堆疊（截斷）"),
    ("params", "MAP<STRING, STRING>", "job 參數（不含疑似機敏的參數）"),
    ("code_version", "STRING", "部署的 git commit"),
    ("notebook_path", "STRING", "執行的 notebook 路徑"),
]
COLUMN_NAMES = [c[0] for c in LOG_COLUMNS]
SPARK_SCHEMA_DDL = ", ".join(f"`{name}` {dtype}" for name, dtype, _ in LOG_COLUMNS)
FILE_FIELDS = ("role", "path", "size_bytes", "rows", "action")

# Job parameter name -> context field. Values are dynamic value references set in the job definitions.
CONTEXT_PARAMS = {
    "log_job_id": "job_id",
    "log_job_name": "job_name",
    "log_job_run_id": "job_run_id",
    "log_trigger_type": "trigger_type",
    "upstream_run_id": "upstream_run_id",
}
# Notebook context tag -> context field (tags are undocumented; the first tag present wins).
# In a multi-task job run, runId is the task run and multitaskParentRunId is the job run.
CONTEXT_TAGS = {
    "task_run_id": ("runId", "taskRunId"),
    "task_key": ("taskKey",),
    "attempt": ("taskExecutionCount", "attempt", "taskAttempt"),
    "job_id": ("jobId",),
    "job_run_id": ("multitaskParentRunId", "jobRunId"),
}
INT_CONTEXT_FIELDS = {"job_id", "job_run_id", "task_run_id", "attempt", "upstream_run_id"}
SENSITIVE_PARAM_PATTERN = re.compile(r"secret|token|password|passwd|credential|api_?key", re.IGNORECASE)
MAX_MESSAGE_CHARS = 4000
MAX_TRACE_CHARS = 16000


def _utcnow() -> datetime:
    # Timezone-aware, so Spark stores the right instant whatever the session time zone is
    return datetime.now(timezone.utc)


def parse_int(value: Any) -> int | None:
    """'123' → 123；空白、沒被替換的 '{{job.run_id}}'、非數字 → None。"""
    try:
        return int(str(value).strip())
    except (TypeError, ValueError):
        return None


def truncate(text: str | None, limit: int) -> str | None:
    if text is None or len(text) <= limit:
        return text
    return text[: limit - 40] + f"\n...（截斷，原長 {len(text):,} 字元）"


def read_param(get: Callable[[str], str], name: str) -> str | None:
    """讀 job 參數；參數不存在（舊 job、手動執行）時回傳 None，不拋錯。"""
    try:
        value = get(name)
    except Exception:
        return None
    return value.strip() if isinstance(value, str) else value


def read_context(get: Callable[[str], str]) -> dict[str, Any]:
    """從 job 參數讀 Databricks 上下文；缺少或沒被替換的值記為 None。"""
    ctx: dict[str, Any] = {}
    for param, key in CONTEXT_PARAMS.items():
        raw = read_param(get, param)
        if key in INT_CONTEXT_FIELDS:
            ctx[key] = parse_int(raw)
        else:
            ctx[key] = raw if raw and not (raw.startswith("{{") and raw.endswith("}}")) else None
    return ctx


def read_notebook_tags(dbutils) -> dict[str, str]:
    """notebook context 的 tags（jobId / runId / taskKey ...）；不在 job 裡或 API 不同時回傳空 dict。"""
    try:
        ctx = dbutils.notebook.entry_point.getDbutils().notebook().getContext()
        tags = json.loads(ctx.toJson()).get("tags") or {}
        return {str(k): str(v) for k, v in tags.items()}
    except Exception:
        return {}


def merge_tag_context(ctx: dict[str, Any], tags: dict[str, str]) -> dict[str, Any]:
    """用 notebook tags 補上 ctx 缺的欄位（job 參數有值的優先）。"""
    merged = dict(ctx)
    for key, tag_names in CONTEXT_TAGS.items():
        if merged.get(key) is not None:
            continue
        raw = next((tags[t] for t in tag_names if tags.get(t)), None)
        merged[key] = parse_int(raw) if key in INT_CONTEXT_FIELDS else raw
    return merged


def collect_params(get: Callable[[str], str], names: Iterable[str]) -> dict[str, str]:
    """收集要記錄的 job 參數，略過不存在的參數與名稱疑似機敏的參數。"""
    params = {}
    for name in names:
        if SENSITIVE_PARAM_PATTERN.search(name):
            continue
        value = read_param(get, name)
        if value is not None:
            params[name] = str(value)
    return params


def to_record(row: dict) -> tuple:
    """dict → 依 LOG_COLUMNS 順序的 tuple；files 的每個 struct 也轉成 tuple。"""
    files = [tuple(f.get(k) for k in FILE_FIELDS) for f in row.get("files") or []]
    return tuple(files if name == "files" else row.get(name) for name in COLUMN_NAMES)


def sql_string(text: str) -> str:
    """Python 字串 → Spark SQL 單引號字串常值。"""
    return "'" + text.replace("\\", "\\\\").replace("'", "\\'") + "'"


def table_ddl(table: str) -> str:
    cols = ",\n  ".join(f"`{name}` {dtype} COMMENT {sql_string(comment)}" for name, dtype, comment in LOG_COLUMNS)
    return (
        f"CREATE TABLE IF NOT EXISTS {table} (\n  {cols}\n)\n"
        "COMMENT 'giscovery 爬蟲 / ETL / geoNormalize 的執行紀錄：每個 task run 一筆 START、一筆 END（只 append）'"
    )


def view_name(table: str) -> str:
    """gis.log.giscovery_run_log → gis.log.v_giscovery_run_log_latest"""
    *prefix, name = table.split(".")
    return ".".join([*prefix, f"v_{name}_latest"])


def view_ddl(table: str) -> str:
    return (
        f"CREATE OR REPLACE VIEW {view_name(table)}\n"
        "COMMENT '每個 task run（run_key）只取最新一筆；status 仍是 RUNNING 且久未結束，代表被取消、逾時或還在跑'\n"
        "AS SELECT * EXCEPT (_rn) FROM (\n"
        # END always wins over START, whatever the timestamps
        f"  SELECT *, row_number() OVER (PARTITION BY run_key ORDER BY (event_type = 'END') DESC, logged_at DESC) AS _rn FROM {table}\n"
        ") WHERE _rn = 1"
    )


def missing_columns(existing: Iterable[str]) -> list[tuple[str, str, str]]:
    have = {c.lower() for c in existing}
    return [c for c in LOG_COLUMNS if c[0].lower() not in have]


def ensure_log_table(spark, table: str) -> None:
    """建立 schema / 表 / view；表已存在但少了新版欄位時補上（只加欄位，不改不刪）。"""
    catalog_schema = ".".join(table.split(".")[:-1])
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {catalog_schema}")
    spark.sql(table_ddl(table))
    for name, dtype, comment in missing_columns(spark.table(table).columns):
        spark.sql(f"ALTER TABLE {table} ADD COLUMNS (`{name}` {dtype} COMMENT {sql_string(comment)})")
        print(f"* added column {name} to {table}")
    spark.sql(view_ddl(table))


@dataclass
class RunLogger:
    """一次 task run 的紀錄。start() 寫 START，finish() 寫 END；中間用 add_file / metric / set 累積內容。"""

    spark: Any
    table: str | None
    project: str
    stage: str
    task_name: str | None
    context: dict[str, Any] = field(default_factory=dict)
    params: dict[str, str] = field(default_factory=dict)
    code_version: str | None = None
    notebook_path: str | None = None
    mode: str | None = None
    rows_in: int | None = None
    rows_out: int | None = None
    files: list[dict[str, Any]] = field(default_factory=list)
    metrics: dict[str, int] = field(default_factory=dict)
    run_key: str = field(default_factory=lambda: uuid.uuid4().hex)
    started_at: datetime | None = None
    finished: bool = False

    def add_file(self, role: str, path: str, *, size_bytes: int | None = None, rows: int | None = None, action: str | None = None):
        self.files.append({"role": role, "path": path, "size_bytes": size_bytes, "rows": rows, "action": action})

    def metric(self, name: str, value: int | float | None, *, add: bool = False):
        if value is None:
            return
        value = int(value)
        self.metrics[name] = self.metrics.get(name, 0) + value if add else value

    def set(self, **values):
        for key in ("mode", "rows_in", "rows_out"):
            if key in values:
                setattr(self, key, values.pop(key))
        if values:
            raise TypeError(f"unknown fields: {sorted(values)}")

    def build_row(self, event_type: str, status: str, *, ended_at: datetime | None = None, error: BaseException | None = None) -> dict:
        ctx = self.context
        error_trace = None
        if error is not None:
            error_trace = "".join(traceback.format_exception(type(error), error, error.__traceback__))
        return {
            "event_id": uuid.uuid4().hex,
            "event_type": event_type,
            "logged_at": _utcnow(),
            "run_key": self.run_key,
            "project": self.project,
            "stage": self.stage,
            "mode": self.mode,
            "task_name": self.task_name,
            # A crawler job run starts the chain; etl / geo runs receive its id as upstream_run_id
            "pipeline_run_id": ctx.get("upstream_run_id") or ctx.get("job_run_id"),
            "job_id": ctx.get("job_id"),
            "job_name": ctx.get("job_name"),
            "job_run_id": ctx.get("job_run_id"),
            "task_key": ctx.get("task_key"),
            "task_run_id": ctx.get("task_run_id"),
            "attempt": ctx.get("attempt"),
            "trigger_type": ctx.get("trigger_type"),
            "status": status,
            "started_at": self.started_at,
            "ended_at": ended_at,
            "duration_sec": (ended_at - self.started_at).total_seconds() if ended_at and self.started_at else None,
            "rows_in": self.rows_in,
            "rows_out": self.rows_out,
            "files": [dict(f) for f in self.files] if event_type == "END" else [],
            "metrics": dict(self.metrics) if event_type == "END" else {},
            "error_class": type(error).__name__ if error is not None else None,
            "error_message": truncate(str(error), MAX_MESSAGE_CHARS) if error is not None else None,
            "error_trace": truncate(error_trace, MAX_TRACE_CHARS),
            "params": dict(self.params),
            "code_version": self.code_version,
            "notebook_path": self.notebook_path,
        }

    def _write(self, row: dict) -> None:
        if not self.table:
            print("[run_log] log_table 參數未設定，略過寫入")
            return
        try:
            # DDL string schema: parsed by Spark itself, so it also works on Spark Connect (serverless)
            self.spark.createDataFrame([to_record(row)], SPARK_SCHEMA_DDL).write.mode("append").saveAsTable(self.table)
        except Exception as e:  # never let logging break or mask the job itself
            print(f"[run_log] warning: failed to write {row['event_type']} to {self.table}: {type(e).__name__}: {e}")

    def start(self) -> "RunLogger":
        self.started_at = _utcnow()
        self._write(self.build_row("START", "RUNNING"))
        return self

    def finish(self, error: BaseException | None = None) -> None:
        """寫 END（只寫一次）。error 為 None 時 status=SUCCEEDED，否則 FAILED。"""
        if self.finished:
            return
        self.finished = True
        if self.started_at is None:
            self.started_at = _utcnow()
        row = self.build_row("END", "FAILED" if error is not None else "SUCCEEDED", ended_at=_utcnow(), error=error)
        self._write(row)
        print(f"[run_log] {row['status']} run_key={self.run_key} duration={row['duration_sec']:.1f}s metrics={self.metrics}")


def notebook_logger(spark, dbutils, *, stage: str, task_name: str | None, param_names: Iterable[str], project: str = "giscovery") -> RunLogger:
    """notebook 用：從 job 參數讀 log_table / code_version / Databricks 上下文，建立 RunLogger（尚未 start）。"""
    get = dbutils.widgets.get
    try:
        notebook_path = dbutils.notebook.entry_point.getDbutils().notebook().getContext().notebookPath().get()
    except Exception:
        notebook_path = None
    return RunLogger(
        spark=spark,
        table=read_param(get, "log_table") or None,
        project=project,
        stage=stage,
        task_name=task_name,
        context=merge_tag_context(read_context(get), read_notebook_tags(dbutils)),
        params=collect_params(get, param_names),
        code_version=read_param(get, "code_version") or None,
        notebook_path=notebook_path,
    )
