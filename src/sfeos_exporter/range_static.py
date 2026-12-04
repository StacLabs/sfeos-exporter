from __future__ import annotations

import re
import time
from pathlib import Path

from fastapi import HTTPException, Request
from fastapi.responses import FileResponse, Response

from .security import safe_export_path
from .writer import FORMAT_DETAILS

FILENAME_RE = re.compile(r"^[a-f0-9]{64}\.(parquet|fgb|ndjson)$")


def _parse_range(range_value: str, total_size: int) -> tuple[int, int]:
    if not range_value.startswith("bytes="):
        raise ValueError("Invalid range unit")

    ranges = range_value.removeprefix("bytes=").split(",")
    if len(ranges) != 1:
        raise ValueError("Only single range supported")

    start_s, end_s = ranges[0].split("-", 1)

    if start_s == "":
        length = int(end_s)
        if length <= 0:
            raise ValueError("Invalid suffix length")
        start = max(total_size - length, 0)
        end = total_size - 1
    else:
        start = int(start_s)
        end = int(end_s) if end_s else total_size - 1

    if start > end or start < 0 or end >= total_size:
        raise ValueError("Out of bounds")
    return start, end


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
    total = path.stat().st_size
    headers = {
        "Accept-Ranges": "bytes",
        "ETag": f'"{query_hash}"',
        "Cache-Control": build_cache_control(path, ttl_secs),
    }

    range_header = request.headers.get("range")
    if not range_header:
        response = FileResponse(path, media_type=media_type)
        response.headers.update(headers)
        return response

    try:
        start, end = _parse_range(range_header, total)
    except ValueError:
        return Response(status_code=416, headers={**headers, "Content-Range": f"bytes */{total}"})

    length = end - start + 1
    with path.open("rb") as handle:
        handle.seek(start)
        content = handle.read(length)

    range_headers = {
        **headers,
        "Content-Type": media_type,
        "Content-Range": f"bytes {start}-{end}/{total}",
        "Content-Length": str(length),
    }
    if request.method == "HEAD":
        return Response(status_code=206, headers=range_headers)
    return Response(content=content, status_code=206, media_type=media_type, headers=range_headers)
