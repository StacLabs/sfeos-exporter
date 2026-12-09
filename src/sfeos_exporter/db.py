from __future__ import annotations

import asyncio
import logging
import re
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


def _wild_match(pattern: str, value: str) -> bool:
    """Engine ``simpleMatch`` semantics — ``*`` is the only wildcard; ``?``
    and ``[...]`` are literal characters."""
    if "*" not in pattern:
        return pattern == value
    return re.fullmatch(re.escape(pattern).replace(r"\*", ".*"), value) is not None


def _drop_nested(target: Any, segments: list[str]) -> None:
    """Remove keys matching a dotted exclude path, ``*``-aware per segment,
    recursing into dict and list-of-dict intermediates."""
    if not isinstance(target, dict):
        return
    for key in [k for k in target if _wild_match(segments[0], k)]:
        val = target[key]
        if len(segments) == 1:
            target.pop(key, None)
        elif isinstance(val, dict):
            _drop_nested(val, segments[1:])
        elif isinstance(val, list):
            for el in val:
                _drop_nested(el, segments[1:])


_MISSING: Any = object()


def _select(src: Any, paths: list[list[str]]) -> Any:
    """Keep only keys matching the dotted include paths — engine
    ``_source.includes`` semantics: branches with no match are pruned and
    list intermediates are traversed element-wise."""
    if isinstance(src, dict):
        out: dict[str, Any] = {}
        for key, val in src.items():
            if any(len(p) == 1 and _wild_match(p[0], key) for p in paths):
                out[key] = val
                continue
            sub = [p[1:] for p in paths if len(p) > 1 and _wild_match(p[0], key)]
            if sub:
                sel = _select(val, sub)
                if sel is not _MISSING:
                    out[key] = sel
        return out if out else _MISSING
    if isinstance(src, list):
        items = []
        for el in src:
            if isinstance(el, (dict, list)):
                sel = _select(el, paths)
                if sel is not _MISSING:
                    items.append(sel)
        return items if items else _MISSING
    return _MISSING


def apply_asset_fields(
    source: dict[str, Any],
    included_fields: list[str],
    excluded_fields: list[str],
) -> dict[str, Any]:
    """Apply ``assets.*`` include/exclude paths client-side, reshaping
    ``STAC_INDEX_ASSETS`` array-form assets first when needed.

    ``assets.*`` paths are never sent to the engine (see
    ``_build_source_filter``): in array mode the engine would match keys
    *inside* asset entries — ``assets.href`` would strip ``href`` from every
    asset, ``assets.es_key`` would destroy the reshape key — instead of the
    STAC meaning "asset named X". Applying them here gives identical
    semantics in both index modes, in engine order (includes, then
    excludes):

    - ``assets.NAME`` / ``assets.thumb*`` selects or drops matching assets
      (``*`` is the only wildcard, matching engine ``simpleMatch``)
    - ``assets.NAME.FIELD`` selects or drops a field inside the asset;
      dotted paths recurse (``assets.NAME.a.b``) and ``*`` matches any
      asset (``assets.*.href``) or key
    - ``assets.*`` (or ``assets``) drops the whole mapping

    With ``STAC_INDEX_ASSETS=true`` SFEOS stores assets as a list of objects
    carrying the asset name in ``es_key`` — only the API serializer reshapes
    them into ``{name: {...}}``, and the export path bypasses it. Array-form
    assets are not valid STAC, so detection needs no protocol flag; the
    entries are rebuilt first and field filters applied after.
    """
    assets = source.get("assets")
    if isinstance(assets, list):
        rebuilt: dict[str, Any] = {}
        for entry in assets:
            if not isinstance(entry, dict):
                logger.warning("Dropping non-object asset entry: %r", entry)
                continue
            name = entry.pop("es_key", None)
            if not name:
                logger.warning("Dropping STAC_INDEX_ASSETS entry missing es_key: %r", entry)
                continue
            rebuilt[name] = entry
        source["assets"] = rebuilt
        assets = rebuilt

    if not isinstance(assets, dict):
        return source

    include_paths = [p[len("assets.") :] for p in included_fields if p.startswith("assets.")]
    if include_paths:
        whole = [p for p in include_paths if "." not in p]
        selected: dict[str, Any] = {}
        for name, entry in assets.items():
            if any(_wild_match(p, name) for p in whole):
                selected[name] = entry
                continue
            sub = [
                p.partition(".")[2].split(".")
                for p in include_paths
                if "." in p and _wild_match(p.partition(".")[0], name)
            ]
            sel = _select(entry, sub) if sub else _MISSING
            if sel is not _MISSING:
                selected[name] = sel
        source["assets"] = assets = selected

    asset_paths = [p[len("assets.") :] for p in excluded_fields if p.startswith("assets.")]
    if "assets" in excluded_fields or "*" in asset_paths:
        source.pop("assets", None)
        return source

    name_patterns = [p for p in asset_paths if "." not in p]
    for name in [n for n in assets if any(_wild_match(p, n) for p in name_patterns)]:
        assets.pop(name, None)

    for path in asset_paths:
        name, _, rest = path.partition(".")
        if not rest:
            continue
        for matched in [n for n in assets if _wild_match(name, n)]:
            _drop_nested(assets[matched], rest.split("."))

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
        # `assets.*` paths are applied client-side in apply_asset_fields —
        # at the engine they would match keys inside asset entries, not asset
        # names (array mode) — while bare `assets` stays a valid engine path.
        includes = [i for i in req.fields.include if not i.startswith("assets.")]
        excludes = [e for e in req.fields.exclude if not e.startswith("assets.")]
        if not req.fields.include and not excludes:
            return None

        # With no explicit includes, send only excludes — an includes allow-list
        # would drop every root field not named (collection, stac_extensions,
        # and any non-standard roots). Includes consisting only of `assets.*`
        # paths still get the required-roots allow-list (they stay include-mode).
        if not req.fields.include:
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
                    source = apply_asset_fields(source, req.fields.include, req.fields.exclude)
                    emitted += 1
                    yield source
                search_after = hits[-1].get("sort")
                if not search_after:
                    break
        finally:
            await self.close_pit(pit_id)
