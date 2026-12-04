from __future__ import annotations

import asyncio
import os
from pathlib import Path
from typing import AsyncIterator

import duckdb
import orjson

from .config import Settings
from .security import safe_export_path, validate_query_hash

FORMAT_DETAILS = {
    "parquet": ("parquet", "application/vnd.apache.parquet"),
    "fgb": ("fgb", "application/flatgeobuf"),
    "ndjson": ("ndjson", "application/ndjson"),
}


class ExportWriter:
    def __init__(self, settings: Settings):
        self.settings = settings

    def output_path(self, query_hash: str, fmt: str) -> Path:
        validate_query_hash(query_hash)
        ext, _ = FORMAT_DETAILS[fmt]
        return safe_export_path(self.settings.export_dir, f"{query_hash}.{ext}")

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

    def _build_parquet(self, stage: Path, tmp: Path) -> None:
        tmp.parent.mkdir(parents=True, exist_ok=True)
        duck_tmp = safe_export_path(self.settings.export_dir, ".duckdb_tmp")
        duck_tmp.mkdir(parents=True, exist_ok=True)
        con = duckdb.connect()
        try:
            con.execute(f"SET threads={int(self.settings.duckdb_threads)}")
            con.execute(f"SET memory_limit='{self.settings.duckdb_memory_limit}'")
            con.execute(f"SET temp_directory='{duck_tmp.as_posix()}'")
            con.execute(
                "COPY (SELECT * FROM read_ndjson_auto(?)) TO ? (FORMAT PARQUET, COMPRESSION ZSTD, ROW_GROUP_SIZE 50000)",
                [stage.as_posix(), tmp.as_posix()],
            )
        finally:
            con.close()

    async def _write_fgb(self, query_hash: str, docs: AsyncIterator[dict]) -> tuple[Path, int]:
        out = self.output_path(query_hash, "fgb")
        tmp = Path(f"{out}.tmp")
        stage = safe_export_path(self.settings.export_dir, f".{query_hash}.stage.ndjson")
        count = 0

        with stage.open("wb") as handle:
            async for doc in docs:
                handle.write(orjson.dumps(doc) + b"\n")
                count += 1

        try:
            await asyncio.to_thread(self._build_fgb, stage, tmp)
            os.replace(tmp, out)
            return out, count
        finally:
            if stage.exists():
                stage.unlink()
            if tmp.exists() and not out.exists():
                tmp.unlink()

    def _build_fgb(self, stage: Path, tmp: Path) -> None:
        con = duckdb.connect()
        try:
            con.execute("LOAD spatial")
            con.execute(
                """
                COPY (
                    SELECT
                        id,
                        CASE WHEN geometry IS NULL THEN NULL ELSE ST_GeomFromGeoJSON(CAST(geometry AS VARCHAR)) END AS geometry,
                        CAST(assets AS VARCHAR) AS assets_json,
                        CAST(links AS VARCHAR) AS links_json,
                        * EXCLUDE (id, geometry, assets, links)
                    FROM read_ndjson_auto(?)
                ) TO ? WITH (FORMAT GDAL, DRIVER 'FlatGeobuf', LAYER_CREATION_OPTIONS 'SPATIAL_INDEX=YES')
                """,
                [stage.as_posix(), tmp.as_posix()],
            )
        finally:
            con.close()
