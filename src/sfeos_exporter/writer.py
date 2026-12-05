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
            return await self._write_ndjson(query_hash, docs)
        if fmt == "parquet":
            return await self._write_parquet(query_hash, docs)
        if fmt == "fgb":
            return await self._write_fgb(query_hash, docs)
        raise ValueError(f"Unsupported format: {fmt}")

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
            await asyncio.to_thread(self._build_parquet, stage, tmp)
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
        try:
            con.execute("LOAD spatial")
        except duckdb.Error:
            con.execute("INSTALL spatial")
            con.execute("LOAD spatial")
        con.execute(f"SET threads={int(self.settings.duckdb_threads)}")
        con.execute(f"SET memory_limit='{self.settings.duckdb_memory_limit}'")
        con.execute(f"SET temp_directory={self._sql_path(duck_tmp)}")
        return con

    def _build_parquet(self, stage: Path, tmp: Path) -> None:
        tmp.parent.mkdir(parents=True, exist_ok=True)
        con = self._duckdb_connect()
        try:
            con.execute(
                f"""
                COPY (
                    SELECT
                        CASE WHEN geometry IS NULL THEN NULL
                            ELSE ST_GeomFromGeoJSON(to_json(geometry)) END AS geometry,
                        * EXCLUDE (geometry)
                    FROM read_ndjson_auto(?)
                ) TO {self._sql_path(tmp)}
                    (FORMAT PARQUET, COMPRESSION ZSTD, ROW_GROUP_SIZE 50000, GEOPARQUET_VERSION 'BOTH')
                """,
                [stage.as_posix()],
            )
        finally:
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
            await asyncio.to_thread(self._build_fgb, stage, tmp)
            if not tmp.is_file():
                raise OSError("FGB build produced no output file")
            os.replace(tmp, out)
            return out, count
        finally:
            if stage.exists():
                stage.unlink()
            if tmp.is_file() and not out.exists():
                tmp.unlink()

    def _build_fgb(self, stage: Path, tmp: Path) -> None:
        con = self._duckdb_connect()
        try:
            con.execute(
                f"""
                COPY (
                    SELECT
                        id,
                        CASE WHEN geometry IS NULL THEN NULL
                            ELSE ST_GeomFromGeoJSON(to_json(geometry)) END AS geometry,
                        to_json(assets) AS assets_json,
                        to_json(links) AS links_json,
                        * EXCLUDE (id, geometry, assets, links)
                    FROM read_ndjson_auto(?)
                ) TO {self._sql_path(tmp)}
                    WITH (FORMAT GDAL, DRIVER 'FlatGeobuf', LAYER_CREATION_OPTIONS 'SPATIAL_INDEX=YES')
                """,
                [stage.as_posix()],
            )
        finally:
            con.close()
