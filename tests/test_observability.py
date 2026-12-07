import logging
import sys

import orjson

from sfeos_exporter.observability import JsonFormatter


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
