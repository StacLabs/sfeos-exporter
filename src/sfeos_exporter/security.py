from __future__ import annotations

import re
from pathlib import Path

QUERY_HASH_RE = re.compile(r"^[a-f0-9]{64}$")


def validate_query_hash(query_hash: str) -> str:
    if not QUERY_HASH_RE.fullmatch(query_hash):
        raise ValueError("Invalid query_hash")
    return query_hash


def safe_export_path(export_dir: str, filename: str) -> Path:
    base = Path(export_dir).resolve()
    candidate = (base / filename).resolve()
    if candidate.parent != base:
        raise ValueError("Invalid export path")
    return candidate
