import os
import time
from pathlib import Path

from sfeos_exporter.config import Settings
from sfeos_exporter.writer import ExportWriter


def _touch(path: Path, age_secs: float) -> None:
    path.write_bytes(b"x")
    old = time.time() - age_secs
    os.utime(path, (old, old))


def test_cleanup_stale_files(tmp_path):
    writer = ExportWriter(Settings(export_dir=str(tmp_path)))

    stale_hash = "a" * 64
    active_hash = "b" * 64
    fresh_hash = "c" * 64

    _touch(tmp_path / f"{stale_hash}.parquet", 7200)
    _touch(tmp_path / f"{stale_hash}.ndjson.tmp", 7200)
    _touch(tmp_path / f".{stale_hash}.stage.ndjson", 7200)
    _touch(tmp_path / f"{active_hash}.parquet", 7200)
    _touch(tmp_path / f".{active_hash}.stage.ndjson", 7200)
    _touch(tmp_path / f"{fresh_hash}.fgb", 10)
    duck_tmp = tmp_path / ".duckdb_tmp"
    duck_tmp.mkdir()
    _touch(duck_tmp / "stale-spill.tmp", 7200)
    _touch(duck_tmp / "fresh-spill.tmp", 10)
    (tmp_path / "unrelated.txt").write_text("keep")

    removed = writer.cleanup_stale_files(3600, {active_hash})

    assert removed == 4
    assert not (tmp_path / f"{stale_hash}.parquet").exists()
    assert not (tmp_path / f"{stale_hash}.ndjson.tmp").exists()
    assert not (tmp_path / f".{stale_hash}.stage.ndjson").exists()
    assert (tmp_path / f"{active_hash}.parquet").exists()
    assert (tmp_path / f".{active_hash}.stage.ndjson").exists()
    assert (tmp_path / f"{fresh_hash}.fgb").exists()
    assert (tmp_path / "unrelated.txt").exists()
    assert (tmp_path / ".duckdb_tmp").exists()
    assert not (duck_tmp / "stale-spill.tmp").exists()
    assert (duck_tmp / "fresh-spill.tmp").exists()
