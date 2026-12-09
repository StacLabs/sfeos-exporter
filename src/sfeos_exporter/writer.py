from __future__ import annotations

import asyncio
import logging
import os
import re
import shutil
import time
from collections.abc import AsyncIterator
from pathlib import Path

import duckdb
import orjson

from .config import Settings
from .security import safe_export_path, validate_query_hash

logger = logging.getLogger(__name__)
duckdb_logger = logging.getLogger("sfeos_exporter.duckdb")

_DUCKDB_LOG_LEVELS = {"TRACE", "DEBUG", "INFO", "WARNING", "ERROR", "FATAL"}
_DUCKDB_TO_PY_LEVEL = {
    "TRACE": logging.DEBUG,
    "DEBUG": logging.DEBUG,
    "INFO": logging.INFO,
    "WARN": logging.WARNING,
    "WARNING": logging.WARNING,
    "ERROR": logging.ERROR,
    "FATAL": logging.CRITICAL,
}

FORMAT_DETAILS = {
    "parquet": ("parquet", "application/vnd.apache.parquet"),
    "fgb": ("fgb", "application/flatgeobuf"),
    "ndjson": ("ndjson", "application/ndjson"),
}

_ARTIFACT_RE = re.compile(r"^\.?([a-f0-9]{64})(\..+)$")
_ARTIFACT_SUFFIXES = {
    ".parquet",
    ".fgb",
    ".ndjson",
    ".parquet.meta",
    ".fgb.meta",
    ".ndjson.meta",
    ".parquet.tmp",
    ".fgb.tmp",
    ".ndjson.tmp",
    ".tmp.fgb",
    ".stage.ndjson",
}


class ExportWriter:
    def __init__(self, settings: Settings):
        self.settings = settings

    def output_path(self, query_hash: str, fmt: str) -> Path:
        validate_query_hash(query_hash)
        ext, _ = FORMAT_DETAILS[fmt]
        return safe_export_path(self.settings.export_dir, f"{query_hash}.{ext}")

    def cleanup_stale_files(self, ttl_secs: int, active_hashes: set[str]) -> int:
        cutoff = time.time() - ttl_secs
        removed = 0
        export_dir = Path(self.settings.export_dir)
        for path in export_dir.iterdir():
            match = _ARTIFACT_RE.match(path.name)
            if not match or match.group(2) not in _ARTIFACT_SUFFIXES:
                continue
            if match.group(1) in active_hashes:
                continue
            try:
                if path.stat().st_mtime > cutoff:
                    continue
                if path.is_dir():
                    shutil.rmtree(path)
                elif path.is_file():
                    path.unlink()
                else:
                    continue
                removed += 1
            except OSError:
                continue

        duck_tmp = export_dir / ".duckdb_tmp"
        if duck_tmp.is_dir():
            for path in duck_tmp.iterdir():
                try:
                    if path.is_file() and path.stat().st_mtime <= cutoff:
                        path.unlink()
                        removed += 1
                except OSError:
                    continue

        if removed:
            logger.info("Sweeper removed %d stale artifact(s)", removed)
        return removed

    async def write(
        self,
        query_hash: str,
        fmt: str,
        docs: AsyncIterator[dict],
    ) -> tuple[Path, int]:
        if fmt == "ndjson":
            out, count = await self._write_ndjson(query_hash, docs)
        elif fmt == "parquet":
            out, count = await self._write_parquet(query_hash, docs)
        elif fmt == "fgb":
            out, count = await self._write_fgb(query_hash, docs)
        else:
            raise ValueError(f"Unsupported format: {fmt}")
        self._write_meta(out, count)
        return out, count

    @staticmethod
    def _write_meta(out: Path, item_count: int) -> None:
        out.with_name(out.name + ".meta").write_bytes(orjson.dumps({"item_count": item_count}))

    async def _write_ndjson(self, query_hash: str, docs: AsyncIterator[dict]) -> tuple[Path, int]:
        out = self.output_path(query_hash, "ndjson")
        tmp = Path(f"{out}.tmp")
        count = 0
        tmp.parent.mkdir(parents=True, exist_ok=True)

        with tmp.open("wb") as handle:
            async for doc in docs:
                handle.write(orjson.dumps(doc) + b"\n")
                count += 1

        os.replace(tmp, out)
        return out, count

    async def _write_parquet(self, query_hash: str, docs: AsyncIterator[dict]) -> tuple[Path, int]:
        out = self.output_path(query_hash, "parquet")
        tmp = Path(f"{out}.tmp")
        stage = safe_export_path(self.settings.export_dir, f".{query_hash}.stage.ndjson")
        count = 0

        with stage.open("wb") as handle:
            async for doc in docs:
                handle.write(orjson.dumps(doc) + b"\n")
                count += 1

        try:
            await asyncio.to_thread(self._build_parquet, stage, tmp, query_hash)
            os.replace(tmp, out)
            return out, count
        finally:
            if stage.exists():
                stage.unlink()
            if tmp.exists() and not out.exists():
                tmp.unlink()

    @staticmethod
    def _sql_path(path: Path) -> str:
        return "'" + path.as_posix().replace("'", "''") + "'"

    def _duckdb_connect(self) -> duckdb.DuckDBPyConnection:
        duck_tmp = safe_export_path(self.settings.export_dir, ".duckdb_tmp")
        duck_tmp.mkdir(parents=True, exist_ok=True)
        con = duckdb.connect()
        log_level = str(self.settings.duckdb_log_level).upper()
        if log_level == "WARN":
            log_level = "WARNING"
        if log_level not in _DUCKDB_LOG_LEVELS:
            log_level = "WARNING"
        con.execute("SET enable_logging=true")
        con.execute(f"SET logging_level='{log_level}'")
        try:
            con.execute("LOAD spatial")
        except duckdb.Error:
            con.execute("INSTALL spatial")
            con.execute("LOAD spatial")
        con.execute(f"SET threads={int(self.settings.duckdb_threads)}")
        con.execute(f"SET memory_limit='{self.settings.duckdb_memory_limit}'")
        con.execute(f"SET temp_directory={self._sql_path(duck_tmp)}")
        return con

    @staticmethod
    def _drain_duckdb_logs(con: duckdb.DuckDBPyConnection, query_hash: str) -> None:
        try:
            rows = con.execute("SELECT timestamp, type, log_level, message FROM duckdb_logs()").fetchall()
        except duckdb.Error:
            return
        for ts, log_type, log_level, message in rows:
            duckdb_logger.log(
                _DUCKDB_TO_PY_LEVEL.get(str(log_level).upper(), logging.INFO),
                "duckdb %s: %s",
                log_type or "log",
                message,
                extra={
                    "query_hash": query_hash,
                    "duckdb_log_type": str(log_type or ""),
                    "duckdb_ts": str(ts),
                },
            )

    def _stage_columns(self, con: duckdb.DuckDBPyConnection, stage: Path) -> set[str]:
        """Columns actually present in the staged NDJSON — fields.exclude and
        normalization can drop id/geometry/assets/links entirely."""
        return {
            d[0] for d in con.execute(f"SELECT * FROM read_ndjson_auto({self._sql_path(stage)}) LIMIT 0").description
        }

    def _build_parquet(self, stage: Path, tmp: Path, query_hash: str) -> None:
        tmp.parent.mkdir(parents=True, exist_ok=True)
        con = self._duckdb_connect()
        try:
            cols = self._stage_columns(con, stage)
            select = (
                [
                    "CASE WHEN geometry IS NULL THEN NULL ELSE ST_GeomFromGeoJSON(to_json(geometry)) END AS geometry",
                    "* EXCLUDE (geometry)",
                ]
                if "geometry" in cols
                else ["*"]
            )
            con.execute(
                f"""
                COPY (
                    SELECT
                        {", ".join(select)}
                    FROM read_ndjson_auto(?)
                ) TO {self._sql_path(tmp)}
                    (FORMAT PARQUET, COMPRESSION ZSTD, ROW_GROUP_SIZE 50000, GEOPARQUET_VERSION 'BOTH')
                """,
                [stage.as_posix()],
            )
        finally:
            self._drain_duckdb_logs(con, query_hash)
            con.close()

    async def _write_fgb(self, query_hash: str, docs: AsyncIterator[dict]) -> tuple[Path, int]:
        out = self.output_path(query_hash, "fgb")
        tmp = out.with_name(f".{query_hash}.tmp.fgb")
        stage = safe_export_path(self.settings.export_dir, f".{query_hash}.stage.ndjson")
        count = 0

        with stage.open("wb") as handle:
            async for doc in docs:
                handle.write(orjson.dumps(doc) + b"\n")
                count += 1

        try:
            await asyncio.to_thread(self._build_fgb, stage, tmp, query_hash)
            if not tmp.is_file():
                raise OSError("FGB build produced no output file")
            os.replace(tmp, out)
            return out, count
        finally:
            if stage.exists():
                stage.unlink()
            if tmp.is_file() and not out.exists():
                tmp.unlink()

    def _build_fgb(self, stage: Path, tmp: Path, query_hash: str) -> None:
        con = self._duckdb_connect()
        try:
            cols = self._stage_columns(con, stage)

            # GDAL cannot create a spatial index on a layer containing NULL
            # geometries — nor on a layer with no geometry column at all —
            # so detect either up front and drop the index for the whole
            # file rather than failing the export.
            missing_or_null_geom = (
                "geometry" not in cols
                or con.execute(
                    f"SELECT count(*) FROM read_ndjson_auto({self._sql_path(stage)}) WHERE geometry IS NULL"
                ).fetchone()[0]
                > 0
            )
            spatial_index = "NO" if missing_or_null_geom else "YES"
            if missing_or_null_geom and "geometry" in cols:
                logger.warning(
                    "export %s: NULL geometry present, writing FGB without spatial index",
                    query_hash,
                )

            # fields.exclude/normalization can leave id/geometry/assets/links
            # out of the stage entirely — reference only columns that exist
            # so the projection binds.
            projections = []
            consumed = []
            if "id" in cols:
                projections.append("id")
                consumed.append("id")
            if "geometry" in cols:
                projections.append(
                    "CASE WHEN geometry IS NULL THEN NULL ELSE ST_GeomFromGeoJSON(to_json(geometry)) END AS geometry"
                )
                consumed.append("geometry")
            for col in ("assets", "links"):
                if col in cols:
                    projections.append(f"to_json({col}) AS {col}_json")
                    consumed.append(col)
            star = "*" if not consumed else f"* EXCLUDE ({', '.join(consumed)})"

            con.execute(
                f"""
                COPY (
                    SELECT
                        {", ".join([*projections, star])}
                    FROM read_ndjson_auto(?)
                ) TO {self._sql_path(tmp)}
                    WITH (FORMAT GDAL, DRIVER 'FlatGeobuf', LAYER_CREATION_OPTIONS 'SPATIAL_INDEX={spatial_index}')
                """,
                [stage.as_posix()],
            )
        finally:
            self._drain_duckdb_logs(con, query_hash)
            con.close()
