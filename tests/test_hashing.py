from sfeos_exporter.hashing import canonical_hash_string, compute_query_hash


def test_golden_canonical_string():
    payload = {
        "query_hash": "ignored",
        "schema_version": 1,
        "format": "parquet",
        "indices": ["items-b", "items-a", "items-a"],
        "query": {"range": {"properties.eo:cloud_cover": {"lte": 10.0}}},
        "sort": [{"_shard_doc": "asc"}],
        "fields": {"include": [], "exclude": []},
        "normalization": {"strip_root_fields": ["bbox_shape"], "strip_link_rels": ["self", "self"]},
        "max_items": 1000,
        "wait_secs": 15,
    }

    assert (
        canonical_hash_string(payload)
        == '{"fields":{"exclude":[],"include":[]},"format":"parquet","indices":["items-a","items-b"],"max_items":1000,"normalization":{"strip_link_rels":["self"],"strip_root_fields":["bbox_shape"]},"query":{"range":{"properties.eo:cloud_cover":{"lte":10}}},"schema_version":1,"sort":[{"_shard_doc":"asc"}]}'  # noqa: E501
    )


def test_hash_is_hex_sha256():
    payload = {
        "schema_version": 1,
        "format": "ndjson",
        "indices": ["items"],
        "query": {"match_all": {}},
        "sort": [{"_shard_doc": "asc"}],
        "fields": {"include": [], "exclude": []},
        "normalization": {"strip_root_fields": [], "strip_link_rels": []},
        "max_items": 10,
    }
    digest = compute_query_hash(payload)
    assert len(digest) == 64
    int(digest, 16)
