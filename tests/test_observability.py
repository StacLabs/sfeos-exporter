import logging
import sys

import orjson
import pytest
from prometheus_client import generate_latest

from sfeos_exporter.config import Settings
from sfeos_exporter.db import _timed_db
from sfeos_exporter.observability import JsonFormatter
from sfeos_exporter.writer import ExportWriter


def test_json_formatter_fields():
    record = logging.LogRecord("test", logging.WARNING, __file__, 10, "hello %s", ("world",), None)
    record.request_id = "req-1"
    record.query_hash = "abc"

    payload = orjson.loads(JsonFormatter().format(record))

    assert payload["msg"] == "hello world"
    assert payload["level"] == "warning"
    assert payload["logger"] == "test"
    assert payload["request_id"] == "req-1"
    assert payload["query_hash"] == "abc"
    assert payload["ts"].endswith("Z")
    assert "args" not in payload


def test_json_formatter_exception():
    try:
        raise ValueError("boom")
    except ValueError:
        record = logging.LogRecord("test", logging.ERROR, __file__, 10, "fail", (), sys.exc_info())

    payload = orjson.loads(JsonFormatter().format(record))
    assert "ValueError: boom" in payload["exception"]


def test_duckdb_logs_drain(caplog, tmp_path):
    writer = ExportWriter(Settings(export_dir=str(tmp_path)))
    con = writer._duckdb_connect()
    try:
        con.execute("SELECT write_log('hello from duckdb')")
        with caplog.at_level(logging.INFO, logger="sfeos_exporter.duckdb"):
            writer._drain_duckdb_logs(con, "a" * 64)
    finally:
        con.close()

    messages = [r.getMessage() for r in caplog.records]
    assert any("hello from duckdb" in m for m in messages)
    record = next(r for r in caplog.records if "hello from duckdb" in r.getMessage())
    assert record.query_hash == "a" * 64


def test_db_request_metric():
    with _timed_db("count"):
        pass

    with pytest.raises(ValueError), _timed_db("count"):
        raise ValueError("boom")

    body = generate_latest().decode()
    assert 'db_request_duration_seconds_count{operation="count",status="ok"}' in body
    assert 'db_request_duration_seconds_count{operation="count",status="error"}' in body
