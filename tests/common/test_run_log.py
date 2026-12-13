import re

import pytest

from common import run_log
from common.run_log import (
    COLUMN_NAMES,
    LOG_COLUMNS,
    RunLogger,
    collect_params,
    merge_tag_context,
    missing_columns,
    parse_int,
    read_context,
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


def test_read_context_parses_ints_and_tolerates_missing_or_unsubstituted():
    ctx = read_context(_getter({
        "log_job_id": "11", "log_job_name": "cathayATM", "log_job_run_id": "22",
        "log_trigger_type": "{{job.trigger.type}}",
    }))
    assert ctx == {"job_id": 11, "job_name": "cathayATM", "job_run_id": 22, "trigger_type": None, "upstream_run_id": None}


def test_merge_tag_context_fills_task_fields_and_keeps_job_params():
    ctx = {"job_id": 11, "job_run_id": None, "trigger_type": "periodic"}
    tags = {"jobId": "99", "multitaskParentRunId": "22", "runId": "33", "taskKey": "crawl", "attempt": "x"}
    assert merge_tag_context(ctx, tags) == {
        "job_id": 11, "job_run_id": 22, "trigger_type": "periodic", "task_run_id": 33, "task_key": "crawl", "attempt": None,
    }
    assert merge_tag_context({}, {})["task_run_id"] is None


def test_read_notebook_tags_tolerates_missing_context():
    class NoContext:
        notebook = None

    assert run_log.read_notebook_tags(NoContext()) == {}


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
    assert "(event_type = 'END') DESC" in v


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
