from __future__ import annotations

import re
import time
from pathlib import Path

from fastapi import HTTPException, Request
from fastapi.responses import FileResponse, Response

from .security import safe_export_path
from .writer import FORMAT_DETAILS

FILENAME_RE = re.compile(r"^[a-f0-9]{64}\.(parquet|fgb|ndjson)$")


def build_cache_control(path: Path, ttl_secs: int) -> str:
    age = max(0, int(time.time() - path.stat().st_mtime))
    remaining = max(ttl_secs - age, 0)
    return f"public, max-age={remaining}"


async def serve_export_file(request: Request, export_dir: str, filename: str, ttl_secs: int) -> Response:
    if not FILENAME_RE.match(filename):
        raise HTTPException(status_code=404, detail="Not found")

    try:
        path = safe_export_path(export_dir, filename)
    except ValueError as exc:
        raise HTTPException(status_code=404, detail="Not found") from exc
    if not path.exists() or not path.is_file():
        raise HTTPException(status_code=404, detail="Not found")

    query_hash = filename.split(".", 1)[0]
    _, media_type = FORMAT_DETAILS[filename.rsplit(".", 1)[-1]]
    etag = f'"{query_hash}"'
    headers = {
        "ETag": etag,
        "Cache-Control": build_cache_control(path, ttl_secs),
    }

    if request.headers.get("if-none-match") == etag:
        return Response(status_code=304, headers=headers)

    # FileResponse handles single- and multi-range requests (206 /
    # multipart/byteranges), suffix ranges, range-end clamping, If-Range
    # (validated against the ETag we set), 400/416, HEAD, and streams the
    # body in chunks without buffering it in memory.
    return FileResponse(path, media_type=media_type, filename=filename, headers=headers)
