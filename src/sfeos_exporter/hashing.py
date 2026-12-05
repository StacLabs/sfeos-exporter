import hashlib
from copy import deepcopy
from typing import Any

import orjson

_SORTED_STRING_LIST_FIELDS = {
    ("indices",),
    ("fields", "include"),
    ("fields", "exclude"),
    ("normalization", "strip_root_fields"),
    ("normalization", "strip_link_rels"),
}


def _normalize_numbers(value: Any) -> Any:
    if isinstance(value, float) and value.is_integer():
        return int(value)
    if isinstance(value, list):
        return [_normalize_numbers(item) for item in value]
    if isinstance(value, dict):
        return {key: _normalize_numbers(val) for key, val in value.items()}
    return value


def _sort_unique_str_array(values: list[str]) -> list[str]:
    return sorted(set(values))


def canonical_hash_payload(payload: dict[str, Any]) -> dict[str, Any]:
    base = {
        "fields": payload.get("fields", {"include": [], "exclude": []}),
        "format": payload["format"],
        "indices": payload.get("indices", []),
        "max_items": payload.get("max_items", 500000),
        "normalization": payload.get(
            "normalization",
            {"strip_link_rels": [], "strip_root_fields": []},
        ),
        "query": payload["query"],
        "schema_version": payload.get("schema_version", 1),
        "sort": payload.get("sort", [{"_shard_doc": "asc"}]),
    }

    normalized = _normalize_numbers(deepcopy(base))
    for path in _SORTED_STRING_LIST_FIELDS:
        ref = normalized
        for key in path[:-1]:
            ref = ref.setdefault(key, {})
        ref[path[-1]] = _sort_unique_str_array(ref.get(path[-1], []))
    return normalized


def canonical_hash_string(payload: dict[str, Any]) -> str:
    canonical = canonical_hash_payload(payload)
    return orjson.dumps(canonical, option=orjson.OPT_SORT_KEYS).decode("utf-8")


def compute_query_hash(payload: dict[str, Any]) -> str:
    canonical = canonical_hash_string(payload).encode("utf-8")
    return hashlib.sha256(canonical).hexdigest()
