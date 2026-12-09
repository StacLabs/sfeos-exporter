from __future__ import annotations

import asyncio
import logging
import time
from collections.abc import AsyncIterator, Iterator
from contextlib import contextmanager
from enum import StrEnum
from typing import Any

import httpx

from .config import Settings
from .metrics import DB_REQUEST_DURATION_SECONDS
from .models import ExportRequest

logger = logging.getLogger(__name__)


@contextmanager
def _timed_db(operation: str) -> Iterator[None]:
    start = time.perf_counter()
    status = "ok"
    try:
        yield
    except Exception:
        status = "error"
        raise
    finally:
        DB_REQUEST_DURATION_SECONDS.labels(operation=operation, status=status).observe(time.perf_counter() - start)


class Flavor(StrEnum):
    OPENSEARCH = "opensearch"
    ELASTICSEARCH = "elasticsearch"


def normalize_source(
    source: dict[str, Any],
    strip_root_fields: list[str],
    strip_link_rels: list[str],
) -> dict[str, Any]:
    for key in strip_root_fields:
        source.pop(key, None)

    if strip_link_rels and isinstance(source.get("links"), list):
        strip_set = set(strip_link_rels)
        source["links"] = [lnk for lnk in source["links"] if lnk.get("rel") not in strip_set]

    return source


def reshape_index_assets(
    source: dict[str, Any],
    excluded_fields: list[str],
) -> dict[str, Any]:
    """Rebuild STAC_INDEX_ASSETS array-form ``assets`` into the STAC dict shape.

    With ``STAC_INDEX_ASSETS=true`` SFEOS stores assets as a list of objects
    carrying the asset name in ``es_key`` — only the API serializer reshapes
    them into ``{name: {...}}``, and the export path bypasses it. Array-form
    assets are not valid STAC, so detection needs no protocol flag.

    ``assets.*`` exclusions can't be applied at the engine either — the asset
    name lives in a value, not a key — so ``excluded_fields`` paths rooted at
    ``assets`` are applied here after the reshape: ``assets.NAME`` drops the
    asset, ``assets.NAME.FIELD`` drops a field inside it, ``assets.*`` (or
    ``assets``) drops the whole mapping.
    """
    assets = source.get("assets")
    if not isinstance(assets, list):
        return source

    asset_excludes = [p[len("assets.") :] for p in excluded_fields if p.startswith("assets.")]
    if "assets" in excluded_fields or "*" in asset_excludes:
        source.pop("assets", None)
        return source

    drop_assets = {p for p in asset_excludes if "." not in p}
    drop_fields = {}
    for path in asset_excludes:
        name, _, field = path.partition(".")
        if field:
            drop_fields.setdefault(name, set()).add(field)

    rebuilt: dict[str, Any] = {}
    for entry in assets:
        if not isinstance(entry, dict):
            continue
        name = entry.pop("es_key", None)
        if not name or name in drop_assets:
            continue
        for field in drop_fields.get(name, ()):
            entry.pop(field, None)
        rebuilt[name] = entry
    source["assets"] = rebuilt
    return source


class DBClient:
    def __init__(self, settings: Settings):
        headers: dict[str, str] = {}
        auth = None

        if settings.db_api_key:
            if settings.db_api_key.startswith("ApiKey ") or settings.db_api_key.startswith("Bearer "):
                headers["Authorization"] = settings.db_api_key
            else:
                headers["Authorization"] = f"ApiKey {settings.db_api_key}"
        elif settings.db_username and settings.db_password:
            auth = (settings.db_username, settings.db_password)

        verify: bool | str = settings.db_verify_certs
        if settings.db_ca_certs:
            verify = settings.db_ca_certs

        self.settings = settings
        self.client = httpx.AsyncClient(
            base_url=settings.db_url.rstrip("/"),
            headers=headers,
            auth=auth,
            timeout=60,
            verify=verify,
        )
        self.flavor = Flavor.OPENSEARCH if settings.db_flavor == Flavor.OPENSEARCH else Flavor.ELASTICSEARCH

    async def close(self) -> None:
        await self.client.aclose()

    async def detect_flavor(self, attempts: int = 5, delay_secs: float = 2.0) -> Flavor:
        if self.settings.db_flavor in (Flavor.OPENSEARCH, Flavor.ELASTICSEARCH):
            self.flavor = Flavor(self.settings.db_flavor)
            return self.flavor

        last_exc: httpx.HTTPError | None = None
        for attempt in range(1, attempts + 1):
            try:
                with _timed_db("detect_flavor"):
                    resp = await self.client.get("/")
                    resp.raise_for_status()
            except httpx.HTTPError as exc:
                last_exc = exc
                logger.warning("DB probe failed (attempt %d/%d): %s", attempt, attempts, exc)
                if attempt < attempts:
                    await asyncio.sleep(delay_secs)
                continue

            distribution = resp.json().get("version", {}).get("distribution")
            self.flavor = Flavor.OPENSEARCH if distribution == "opensearch" else Flavor.ELASTICSEARCH
            logger.info("Detected DB flavor: %s", self.flavor.value)
            return self.flavor

        assert last_exc is not None
        raise last_exc

    async def count(self, indices: list[str], query: dict[str, Any]) -> int:
        indices_csv = ",".join(indices)
        with _timed_db("count"):
            # ignore_unavailable: aliases resolve per-collection regardless of
            # existence, so a missing index must not fail the preflight —
            # matching _search semantics (and yielding count=0 when all are gone).
            resp = await self.client.post(
                f"/{indices_csv}/_count",
                json={"query": query},
                params={"ignore_unavailable": "true"},
            )
            resp.raise_for_status()
            return int(resp.json().get("count", 0))

    async def open_pit(self, indices: list[str], keep_alive: str) -> str:
        indices_csv = ",".join(indices)
        params = {"keep_alive": keep_alive, "ignore_unavailable": "true"}
        with _timed_db("open_pit"):
            if self.flavor == Flavor.OPENSEARCH:
                resp = await self.client.post(
                    f"/{indices_csv}/_search/point_in_time",
                    params=params,
                )
                resp.raise_for_status()
                return resp.json()["pit_id"]

            resp = await self.client.post(f"/{indices_csv}/_pit", params=params)
            resp.raise_for_status()
            return resp.json()["id"]

    async def close_pit(self, pit_id: str) -> None:
        try:
            with _timed_db("close_pit"):
                if self.flavor == Flavor.OPENSEARCH:
                    resp = await self.client.request(
                        "DELETE",
                        "/_search/point_in_time",
                        json={"pit_id": [pit_id]},
                    )
                    if resp.status_code < 400:
                        return
                    resp = await self.client.request("DELETE", "/_search/point_in_time", json={"id": pit_id})
                    resp.raise_for_status()
                    return

                resp = await self.client.request("DELETE", "/_pit", json={"id": pit_id})
                resp.raise_for_status()
        except Exception:
            return

    def _build_source_filter(self, req: ExportRequest) -> dict[str, Any] | None:
        includes = list(req.fields.include)
        excludes = list(req.fields.exclude)
        if not includes and not excludes:
            return None

        # With no explicit includes, send only excludes — an includes allow-list
        # would drop every root field not named (collection, stac_extensions,
        # and any non-standard roots).
        if not includes:
            return {"excludes": sorted(set(excludes))}

        required = {
            "type",
            "stac_version",
            "stac_extensions",
            "id",
            "collection",
            "geometry",
            "bbox",
            "properties",
            "links",
            "assets",
        }
        required -= set(excludes)
        includes = sorted(set(includes).union(required))
        excludes = sorted(set(excludes))
        return {"includes": includes, "excludes": excludes}

    async def page_search(
        self,
        pit_id: str,
        req: ExportRequest,
        keep_alive: str,
        search_after: list[Any] | None,
    ) -> dict[str, Any]:
        body: dict[str, Any] = {
            "size": self.settings.export_batch_size,
            "pit": {"id": pit_id, "keep_alive": keep_alive},
            "query": req.query,
            "sort": req.sort,
        }
        source_filter = self._build_source_filter(req)
        if source_filter:
            body["_source"] = source_filter
        if search_after is not None:
            body["search_after"] = search_after

        with _timed_db("page_search"):
            resp = await self.client.post("/_search", json=body)
            resp.raise_for_status()
            return resp.json()

    async def iterate_sources(self, req: ExportRequest, max_items: int) -> AsyncIterator[dict[str, Any]]:
        pit_id = await self.open_pit(req.indices, self.settings.export_pit_keep_alive)
        emitted = 0
        search_after = None

        try:
            while emitted < max_items:
                page = await self.page_search(pit_id, req, self.settings.export_pit_keep_alive, search_after)
                hits = page.get("hits", {}).get("hits", [])
                if not hits:
                    break

                for hit in hits:
                    if emitted >= max_items:
                        break
                    source = normalize_source(
                        hit.get("_source", {}),
                        req.normalization.strip_root_fields,
                        req.normalization.strip_link_rels,
                    )
                    source = reshape_index_assets(source, req.fields.exclude)
                    emitted += 1
                    yield source
                search_after = hits[-1].get("sort")
                if not search_after:
                    break
        finally:
            await self.close_pit(pit_id)
