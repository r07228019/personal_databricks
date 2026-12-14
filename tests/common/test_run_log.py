import re

import pytest

from common import run_log
from common.run_log import (
    COLUMN_NAMES,
    LOG_COLUMNS,
    RunLogger,
    collect_params,
    context_from_attributes,
    missing_columns,
    parse_int,
    table_ddl,
    to_record,
    truncate,
    view_ddl,
    view_name,
)


def _getter(values: dict):
    def get(name):
        if name not in values:
            raise ValueError(f"No input widget named {name} is defined")  # what dbutils raises
        return values[name]

    return get


@pytest.mark.parametrize("raw, expected", [("123", 123), (" 7 ", 7), ("", None), ("{{job.run_id}}", None), (None, None)])
def test_parse_int(raw, expected):
    assert parse_int(raw) == expected


def test_truncate_keeps_short_and_marks_long():
    assert truncate("abc", 10) == "abc"
    out = truncate("x" * 500, 100)
    assert len(out) < 120 and "截斷" in out and "500" in out


# Attributes as returned by safeToJson() on serverless (2026-12-13 probe, two-task run)
PROBE_ATTRIBUTES = {
    "jobName": "run_log_context_probe_multi", "multitaskParentRunId": "787561126923546", "jobType": "EPHEMERAL",
    "idInJob": "691782513610341", "jobId": "575501599004091", "jobTriggerType": "manual",
    "jobTaskType": "notebook", "runId": "691782513610341",
}


def test_context_from_attributes_maps_job_and_task_runs():
    ctx = context_from_attributes(PROBE_ATTRIBUTES, "1032809625054889")
    assert ctx == {
        "job_id": 575501599004091, "job_name": "run_log_context_probe_multi", "job_run_id": 787561126923546,
        "task_run_id": 691782513610341, "task_key": None, "upstream_run_id": 1032809625054889,
    }


def test_context_from_attributes_tolerates_missing_context():
    ctx = context_from_attributes({}, "")
    assert set(ctx.values()) == {None}
    assert context_from_attributes({"idInJob": "5"})["task_run_id"] == 5  # falls back when runId is missing


class _Enum:
    def __init__(self, value):
        self.value = value


class _Task:
    def __init__(self, run_id, task_key):
        self.run_id, self.task_key = run_id, task_key


class _Run:
    def __init__(self, trigger, tasks):
        self.trigger, self.tasks = trigger, tasks


class _Client:
    def __init__(self, run=None, error=None):
        self.calls = []
        self._run, self._error = run, error
        self.jobs = self

    def get_run(self, run_id):
        self.calls.append(run_id)
        if self._error:
            raise self._error
        return self._run


def test_fetch_job_run_context_reads_job_trigger_and_own_task_key():
    run = _Run(_Enum("PERIODIC"), [_Task(1, "crawl"), _Task(2, "etl"), _Task(3, "crawl")])
    client = _Client(run)
    assert run_log.fetch_job_run_context(100, 3, client) == {"trigger_type": "PERIODIC", "task_key": "crawl"}
    assert client.calls == [100]
    # Unknown task run (e.g. tasks list not returned): trigger only
    assert run_log.fetch_job_run_context(100, 99, _Client(run)) == {"trigger_type": "PERIODIC"}


def test_fetch_job_run_context_skips_without_run_id_and_never_raises(capsys):
    client = _Client(error=RuntimeError("PERMISSION_DENIED"))
    assert run_log.fetch_job_run_context(None, 1, client) == {}
    assert client.calls == []
    assert run_log.fetch_job_run_context(100, 1, client) == {}
    assert "jobs.get_run(100) failed: RuntimeError" in capsys.readouterr().out
    assert run_log.fetch_job_run_context(100, 1, _Client(_Run(None, None))) == {}


def _dbutils_with_context(ctx):
    class Notebook:
        def getContext(self):
            return ctx

    class Inner:
        def notebook(self):
            return Notebook()

    class EntryPoint:
        def getDbutils(self):
            return Inner()

    class NotebookUtils:
        entry_point = EntryPoint()

    class Dbutils:
        notebook = NotebookUtils()

    return Dbutils()


def test_read_context_attributes_parses_safe_to_json_and_tolerates_errors():
    import json

    class Ctx:
        def safeToJson(self):
            return json.dumps({"attributes": PROBE_ATTRIBUTES})

    class BlockedCtx:
        def safeToJson(self):
            raise RuntimeError("Py4JSecurityException: not whitelisted")

    assert run_log.read_context_attributes(_dbutils_with_context(Ctx()))["multitaskParentRunId"] == "787561126923546"
    assert run_log.read_context_attributes(_dbutils_with_context(BlockedCtx())) == {}
    assert run_log.read_context_attributes(object()) == {}


def test_collect_params_skips_missing_and_sensitive():
    get = _getter({"task_name": "a", "secret_scope": "gis-scope", "secret_key": "k", "api_key": "x", "catalog": "gis"})
    assert collect_params(get, ["task_name", "secret_scope", "secret_key", "api_key", "catalog", "not_defined"]) == {
        "task_name": "a", "catalog": "gis",
    }


def test_ddl_covers_every_column_and_view_picks_latest_per_run():
    ddl = table_ddl("gis.log.giscovery_run_log")
    assert ddl.startswith("CREATE TABLE IF NOT EXISTS gis.log.giscovery_run_log")
    assert all(f"`{name}`" in ddl for name in COLUMN_NAMES)
    assert view_name("gis.log.giscovery_run_log") == "gis.log.v_giscovery_run_log_latest"
    v = view_ddl("gis.log.giscovery_run_log")
    assert "PARTITION BY run_key" in v and "FROM gis.log.giscovery_run_log" in v
    assert "(event_type = 'END') DESC" in v and "dense_rank() OVER (PARTITION BY job_run_id, stage" in v


def test_missing_columns_only_reports_new_ones():
    assert missing_columns(COLUMN_NAMES) == []
    assert [c[0] for c in missing_columns([n.upper() for n in COLUMN_NAMES[:-2]])] == COLUMN_NAMES[-2:]


def test_column_names_are_unique_and_simple():
    assert len(set(COLUMN_NAMES)) == len(COLUMN_NAMES)
    assert all(re.fullmatch(r"[a-z_]+", n) for n in COLUMN_NAMES)


class FakeLogger(RunLogger):
    """Captures rows instead of writing to Spark."""

    def _write(self, row):
        self.__dict__.setdefault("rows", []).append(row)


def _logger(**ctx):
    return FakeLogger(
        spark=None, table="t", project="giscovery", stage="etl", task_name="a",
        context={"job_run_id": 22, "task_run_id": 33, **ctx}, params={"task_name": "a"}, code_version="abc",
    )


def test_start_and_success_rows():
    log = _logger(upstream_run_id=10)
    log.start()
    log.set(mode="transform", rows_in=5, rows_out=3)
    log.add_file("output", "/Volumes/x/a.csv", size_bytes=10, rows=3, action="written")
    log.metric("files_copied", 1)
    log.metric("files_copied", 2, add=True)
    log.finish()
    log.finish()  # second call is ignored
    start, end = log.rows
    assert [start["event_type"], start["status"], end["event_type"], end["status"]] == ["START", "RUNNING", "END", "SUCCEEDED"]
    assert start["run_key"] == end["run_key"] and start["event_id"] != end["event_id"]
    assert start["files"] == [] and start["metrics"] == {} and start["ended_at"] is None
    assert end["pipeline_run_id"] == 10  # upstream crawler run wins over this job's own run id
    assert end["rows_in"] == 5 and end["rows_out"] == 3 and end["mode"] == "transform"
    assert end["metrics"] == {"files_copied": 3} and end["files"][0]["path"] == "/Volumes/x/a.csv"
    assert end["duration_sec"] >= 0 and end["started_at"].tzinfo is not None
    assert set(end) == set(COLUMN_NAMES)


def test_failure_row_keeps_error_details_and_own_run_as_pipeline():
    log = _logger()
    log.start()
    try:
        raise TimeoutError("read timed out " + "x" * 10000)
    except TimeoutError as e:
        log.finish(e)
    end = log.rows[-1]
    assert end["status"] == "FAILED" and end["error_class"] == "TimeoutError"
    assert len(end["error_message"]) <= run_log.MAX_MESSAGE_CHARS
    assert "Traceback" in end["error_trace"]
    assert end["pipeline_run_id"] == 22


def test_set_rejects_unknown_fields():
    with pytest.raises(TypeError):
        _logger().set(rowz=1)


def test_to_record_orders_columns_and_flattens_files():
    log = _logger()
    log.start()
    log.add_file("input", "/p", size_bytes=1, action="read")
    log.finish()
    record = to_record(log.rows[-1])
    assert len(record) == len(LOG_COLUMNS)
    assert record[COLUMN_NAMES.index("files")] == [("input", "/p", 1, None, "read")]


def test_write_failure_never_raises(capsys):
    class BrokenSpark:
        def createDataFrame(self, *a, **k):
            raise RuntimeError("table not found")

    log = RunLogger(spark=BrokenSpark(), table="gis.log.x", project="p", stage="crawl", task_name="a")
    log.start()
    log.finish(ValueError("boom"))
    assert "failed to write START" in capsys.readouterr().out


def test_missing_log_table_skips_write(capsys):
    RunLogger(spark=None, table=None, project="p", stage="crawl", task_name="a").start()
    assert "略過寫入" in capsys.readouterr().out


# ---------------------------------------------------------------------------
# Spark-backed test: the row really matches the table schema (CI skips it).
# ---------------------------------------------------------------------------


@pytest.fixture(scope="module")
def spark(tmp_path_factory):
    pyspark_sql = pytest.importorskip("pyspark.sql")
    try:
        session = (
            pyspark_sql.SparkSession.builder.master("local[1]")
            .appName("test_run_log")
            .config("spark.ui.enabled", "false")
            .config("spark.sql.warehouse.dir", str(tmp_path_factory.mktemp("warehouse")))
            .getOrCreate()
        )
    except RuntimeError as e:
        pytest.skip(f"local SparkSession unavailable: {e}")
    yield session
    session.stop()


def test_rows_append_to_a_table_with_the_ddl_schema(spark):
    spark.sql("CREATE DATABASE IF NOT EXISTS log")
    # Databricks defaults to Delta; locally use parquet (USING must come before the table COMMENT)
    ddl = table_ddl("log.giscovery_run_log").replace("\nCOMMENT '", "\nUSING parquet\nCOMMENT '", 1)
    spark.sql(ddl)
    log = RunLogger(spark=spark, table="log.giscovery_run_log", project="giscovery", stage="geo", task_name="a",
                    context={"job_run_id": 1}, params={"task_name": "a"})
    log.start()
    log.add_file("output", "/Volumes/a.parquet", size_bytes=5, rows=2, action="written")
    log.metric("geocode_api_calls", 3)
    log.finish()
    rows = spark.table("log.giscovery_run_log").orderBy("logged_at").collect()
    assert [r.status for r in rows] == ["RUNNING", "SUCCEEDED"]
    assert rows[1].files[0].path == "/Volumes/a.parquet" and rows[1].metrics == {"geocode_api_calls": 3}
    spark.sql(view_ddl("log.giscovery_run_log"))
    latest = spark.table("log.v_giscovery_run_log_latest").collect()
    assert len(latest) == 1 and latest[0].status == "SUCCEEDED"
    # END must win even when both rows carry the same logged_at
    spark.sql("INSERT INTO log.giscovery_run_log (event_type, run_key, status, logged_at) VALUES "
              "('START', 'tie', 'RUNNING', TIMESTAMP'2026-01-01 00:00:00'), ('END', 'tie', 'FAILED', TIMESTAMP'2026-01-01 00:00:00')")
    tie = spark.sql("SELECT status FROM log.v_giscovery_run_log_latest WHERE run_key = 'tie'").collect()
    assert [r.status for r in tie] == ["FAILED"]
    # attempt: a retried task run is the 2nd run of the same stage within the job run
    spark.sql("INSERT INTO log.giscovery_run_log (event_type, run_key, stage, job_run_id, status, started_at, logged_at) VALUES "
              "('END', 'a1', 'crawl', 9, 'FAILED', TIMESTAMP'2026-01-02 00:00:00', TIMESTAMP'2026-01-02 00:01:00'), "
              "('END', 'a2', 'crawl', 9, 'SUCCEEDED', TIMESTAMP'2026-01-02 00:06:00', TIMESTAMP'2026-01-02 00:07:00')")
    attempts = spark.sql("SELECT run_key, attempt FROM log.v_giscovery_run_log_latest WHERE job_run_id = 9 ORDER BY run_key").collect()
    assert [(r.run_key, r.attempt) for r in attempts] == [("a1", 1), ("a2", 2)]
