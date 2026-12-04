# stac-es-os-exporter

Standalone GeoParquet/FlatGeobuf/NDJSON export worker for OpenSearch and Elasticsearch STAC backends.

## Quick start

```bash
uv sync
uv run uvicorn stac_exporter.main:app --reload --port 8001
```

## Development

```bash
uv sync            # install deps + dev group into .venv
uv run pytest      # run tests
uv run ruff check  # lint
uv lock            # regenerate uv.lock after changing deps
```

## Integration sketch (SFEOS, stac-os-rs, stac-server)

```python
import httpx
from stac_exporter.hashing import compute_query_hash

async def export_redirect(exporter_url: str, public_base: str, payload: dict):
    payload = {
        **payload,
        "schema_version": 1,
        "fields": payload.get("fields", {"include": [], "exclude": []}),
        "normalization": payload.get(
            "normalization",
            {"strip_root_fields": ["bbox_shape"], "strip_link_rels": ["self", "root", "parent", "collection"]},
        ),
    }
    payload["query_hash"] = compute_query_hash(payload)

    async with httpx.AsyncClient() as client:
        resp = await client.post(f"{exporter_url}/internal/v1/exports", json=payload)

    body = resp.json()
    if resp.status_code == 200 and body["state"] == "ready":
        return 303, {"Location": f"{public_base}{body['download_path']}"}
    if resp.status_code == 202:
        return 202, {
            "Location": f"{public_base}{body['status_path']}?redirect=true",
            "Retry-After": "5",
        }
    return resp.status_code, body
```
