"""giscovery 執行紀錄（log 表）：每個 notebook task run 寫兩筆，開始一筆 RUNNING、結束一筆 SUCCEEDED / FAILED。

只用 append，不做 UPDATE / MERGE：多個 run 同時寫也不會有 Delta 寫入衝突。
被取消、逾時的 run 若來不及寫 END，只會留下 RUNNING 那筆（來得及的話記成 FAILED）；
v_<表名>_latest view 取每個 run_key 的最新一筆（有 END 就取 END）。

寫 log 是輔助用途，任何寫入錯誤只印 warning，不會讓 job 失敗，也不會蓋掉 job 本身的錯誤。
表與 view 由 updateGiscoveryConfig（每次部署都會跑）以 ensure_log_table 建立，logger 只負責 append。

Databricks 上下文（job_id / job_name / job_run_id / task_run_id）在執行時從 notebook context
的 safeToJson() 讀，見 read_context_attributes；取不到的一律記為 NULL。不用 job 參數帶，原因（2026-12-13 實測）：
    - Run Job task 會把父 job 的參數傳給子 job 的同名參數，子 job 的 {{job.id}} 等會被父 job 的值蓋掉。
    - task 層的 base_parameters 不能和 job 層參數並存，而 {{task.*}} 又不能放在 job 層參數。
    - serverless 上 context 的 toJson() / tags() 不在白名單，只有 safeToJson() 可用。
trigger_type 與 task_key 再用 job_run_id 呼叫 Jobs API get_run 取得，見 fetch_job_run_context：context 的
jobTriggerType 不是 job 層級的觸發方式（2026-12-13 實測排程 run 也是 manual、重試為 retry），所以不用。
第幾次執行（attempt）context 裡沒有：由 view 依同一個 job run 內的執行順序算出。
唯一靠參數帶的是 upstream_run_id：爬蟲 job 觸發子 job 時明確帶 {{job.run_id}}，用來串起同一批資料。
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
    ("task_key", "STRING", "job 內的 task key（由 Jobs API get_run 取得，呼叫失敗時為 NULL）"),
    ("task_run_id", "BIGINT", "Databricks task run id"),
    ("attempt", "INT", "第幾次執行（含重試與 repair）；表內為 NULL，由 v_*_latest view 依同一個 job run 內的執行順序算出"),
    ("trigger_type", "STRING", "job run 的觸發方式（Jobs API 的 trigger）：PERIODIC 排程、ONE_TIME 手動、RUN_JOB_TASK 由其他 job 觸發等；呼叫失敗時為 NULL"),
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

# Context field -> notebook context attributes from safeToJson() (first present wins). Verified on serverless
# for one- and two-task runs: multitaskParentRunId is the job run, runId / idInJob is this task's run.
CONTEXT_ATTRIBUTES = {
    "job_id": ("jobId",),
    "job_name": ("jobName",),
    "job_run_id": ("multitaskParentRunId",),
    "task_run_id": ("runId", "idInJob", "currentRunId"),
    "task_key": ("taskKey",),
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


def read_context_attributes(dbutils) -> dict[str, str]:
    """notebook context 的 attributes（safeToJson）；不在 job 裡或 API 不同時回傳空 dict。"""
    try:
        ctx = dbutils.notebook.entry_point.getDbutils().notebook().getContext()
        attributes = json.loads(ctx.safeToJson()).get("attributes") or {}
        return {str(k): str(v) for k, v in attributes.items()}
    except Exception:
        return {}


def context_from_attributes(attributes: dict[str, str], upstream_run_id: str | None = None) -> dict[str, Any]:
    """attributes → log 欄位用的上下文；取不到的記為 None。"""
    ctx: dict[str, Any] = {}
    for key, names in CONTEXT_ATTRIBUTES.items():
        raw = next((attributes[n] for n in names if attributes.get(n)), None)
        ctx[key] = parse_int(raw) if key in INT_CONTEXT_FIELDS else raw
    ctx["upstream_run_id"] = parse_int(upstream_run_id)
    return ctx


def fetch_job_run_context(job_run_id: int | None, task_run_id: int | None, client: Any = None) -> dict[str, str]:
    """用 Jobs API get_run 取 job 層級的 trigger_type，並依 task_run_id 找出 task_key；失敗只印 warning、回傳空 dict。"""
    if job_run_id is None:
        return {}
    try:
        if client is None:
            from databricks.sdk import WorkspaceClient  # preinstalled on serverless; authenticates from the notebook

            client = WorkspaceClient()
        run = client.jobs.get_run(job_run_id)
    except Exception as e:
        print(f"[run_log] warning: jobs.get_run({job_run_id}) failed: {type(e).__name__}: {e}")
        return {}
    ctx: dict[str, str] = {}
    trigger = getattr(run, "trigger", None)
    if trigger is not None:
        ctx["trigger_type"] = getattr(trigger, "value", None) or str(trigger)
    task = next((t for t in getattr(run, "tasks", None) or [] if task_run_id is not None and t.run_id == task_run_id), None)
    if task is not None and task.task_key:
        ctx["task_key"] = task.task_key
    return ctx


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
        "COMMENT '每個 task run（run_key）只取一筆，有 END 就取 END；attempt 為同一個 job run、同一階段內的第幾次執行（含重試與 repair）'\n"
        "AS SELECT * EXCEPT (_rn, attempt),\n"
        # The notebook context has no attempt number: count task runs of the same stage within one job run
        "  coalesce(attempt, CASE WHEN job_run_id IS NOT NULL THEN\n"
        "    dense_rank() OVER (PARTITION BY job_run_id, stage ORDER BY started_at) END) AS attempt\n"
        "FROM (\n"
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
    """notebook 用：從 job 參數讀 log_table / code_version，從 notebook context 與 Jobs API 讀 Databricks 上下文，建立 RunLogger（尚未 start）。"""
    get = dbutils.widgets.get
    try:
        notebook_path = dbutils.notebook.entry_point.getDbutils().notebook().getContext().notebookPath().get()
    except Exception:
        notebook_path = None
    context = context_from_attributes(read_context_attributes(dbutils), read_param(get, "upstream_run_id"))
    context.update(fetch_job_run_context(context.get("job_run_id"), context.get("task_run_id")))
    return RunLogger(
        spark=spark,
        table=read_param(get, "log_table") or None,
        project=project,
        stage=stage,
        task_name=task_name,
        context=context,
        params=collect_params(get, param_names),
        code_version=read_param(get, "code_version") or None,
        notebook_path=notebook_path,
    )
