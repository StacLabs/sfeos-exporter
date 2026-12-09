import copy
import logging
from unittest.mock import AsyncMock, MagicMock

from sfeos_exporter.config import Settings
from sfeos_exporter.db import DBClient, apply_asset_fields, normalize_source
from sfeos_exporter.models import ExportFields, ExportRequest


def test_strip_root_fields_and_link_rels():
    source = {
        "id": "a",
        "bbox_shape": "remove-me",
        "links": [
            {"rel": "self", "href": "a"},
            {"rel": "root", "href": "b"},
            {"rel": "preview", "href": "c"},
        ],
    }
    out = normalize_source(source, ["bbox_shape"], ["self", "root", "parent", "collection"])
    assert "bbox_shape" not in out
    assert out["links"] == [{"rel": "preview", "href": "c"}]


def _req(include=None, exclude=None) -> ExportRequest:
    return ExportRequest(
        query_hash="a" * 64,
        schema_version=1,
        format="ndjson",
        indices=["items-a"],
        query={"match_all": {}},
        sort=[{"_shard_doc": "asc"}],
        fields=ExportFields(include=include or [], exclude=exclude or []),
    )


class TestBuildSourceFilter:
    def test_no_fields_returns_none(self):
        assert DBClient(Settings())._build_source_filter(_req()) is None

    def test_excludes_only_sends_no_includes(self):
        """include=[] + exclude=[...] must not become an includes allow-list —
        that would drop collection, stac_extensions and any non-standard roots."""
        out = DBClient(Settings())._build_source_filter(
            _req(exclude=["properties.private_data", "bbox_shape"])
        )
        assert out == {"excludes": ["bbox_shape", "properties.private_data"]}
        assert "includes" not in out

    def test_explicit_includes_unions_required_roots(self):
        out = DBClient(Settings())._build_source_filter(_req(include=["properties"]))
        assert set(out["includes"]) >= {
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

    def test_excluded_root_not_readded_by_required(self):
        out = DBClient(Settings())._build_source_filter(
            _req(include=["properties"], exclude=["assets"])
        )
        assert "assets" not in out["includes"]
        assert out["excludes"] == ["assets"]

    def test_assets_star_paths_never_reach_engine(self):
        """In array mode the engine reads assets.<X> as a key inside each asset
        entry: assets.href would strip href from every asset, assets.es_key
        would destroy the reshape key. These paths are applied client-side."""
        out = DBClient(Settings())._build_source_filter(
            _req(exclude=["assets.internal", "assets.internal.href", "properties.private_data"])
        )
        assert out == {"excludes": ["properties.private_data"]}

    def test_only_assets_excludes_yields_no_filter(self):
        assert DBClient(Settings())._build_source_filter(_req(exclude=["assets.internal"])) is None

    def test_assets_star_includes_never_reach_engine(self):
        """include=["assets.thumb"] is applied client-side — the engine gets the
        assets root (via required) and filters nothing at that subpath."""
        out = DBClient(Settings())._build_source_filter(
            _req(include=["properties", "assets.thumbnail"])
        )
        assert "assets.thumbnail" not in out["includes"]
        assert "assets" in out["includes"]

    def test_only_assets_includes_still_include_mode(self):
        """include=["assets.thumb"] must keep the required-roots allow-list —
        include-mode means non-required roots are dropped even when every
        named include is an assets.* path applied client-side."""
        out = DBClient(Settings())._build_source_filter(_req(include=["assets.thumbnail"]))
        assert "assets" in out["includes"]
        assert "assets.thumbnail" not in out["includes"]
        assert "properties" in out["includes"]

    def test_bare_assets_exclusion_stays_at_engine(self):
        out = DBClient(Settings())._build_source_filter(_req(exclude=["assets"]))
        assert out == {"excludes": ["assets"]}


INDEX_ASSETS_DOC = {
    "id": "a",
    "assets": [
        {"es_key": "thumbnail", "href": "http://x/t.png", "type": "image/png"},
        {"es_key": "internal", "href": "s3://private/data.tif", "type": "image/tiff"},
    ],
}

DICT_ASSETS_DOC = {
    "id": "a",
    "assets": {
        "thumbnail": {"href": "http://x/t.png", "type": "image/png"},
        "internal": {"href": "s3://private/data.tif", "type": "image/tiff"},
    },
}


class TestApplyAssetFields:
    def test_dict_assets_untouched_without_excludes(self):
        out = apply_asset_fields(copy.deepcopy(DICT_ASSETS_DOC), [], [])
        assert out["assets"] == DICT_ASSETS_DOC["assets"]

    def test_array_reshaped_to_stac_dict(self):
        out = apply_asset_fields(copy.deepcopy(INDEX_ASSETS_DOC), [], [])
        assert out["assets"] == {
            "thumbnail": {"href": "http://x/t.png", "type": "image/png"},
            "internal": {"href": "s3://private/data.tif", "type": "image/tiff"},
        }

    def test_named_asset_excluded_array_mode(self):
        out = apply_asset_fields(copy.deepcopy(INDEX_ASSETS_DOC), [], ["assets.internal"])
        assert "internal" not in out["assets"]
        assert "thumbnail" in out["assets"]

    def test_named_asset_excluded_dict_mode(self):
        out = apply_asset_fields(copy.deepcopy(DICT_ASSETS_DOC), [], ["assets.internal"])
        assert "internal" not in out["assets"]
        assert "thumbnail" in out["assets"]

    def test_asset_field_excluded(self):
        out = apply_asset_fields(copy.deepcopy(INDEX_ASSETS_DOC), [], ["assets.internal.href"])
        assert "href" not in out["assets"]["internal"]
        assert out["assets"]["internal"]["type"] == "image/tiff"

    def test_nested_asset_field_excluded(self):
        doc = copy.deepcopy(DICT_ASSETS_DOC)
        doc["assets"]["internal"]["auth"] = {"s3": {"secret": "x"}, "public": 1}
        out = apply_asset_fields(doc, [], ["assets.internal.auth.s3"])
        auth = out["assets"]["internal"]["auth"]
        assert "s3" not in auth and auth["public"] == 1

    def test_star_asset_field_excluded(self):
        """assets.*.href drops the field inside every asset."""
        out = apply_asset_fields(copy.deepcopy(INDEX_ASSETS_DOC), [], ["assets.*.href"])
        assert all("href" not in a for a in out["assets"].values())

    def test_glob_asset_name_excluded(self):
        out = apply_asset_fields(copy.deepcopy(INDEX_ASSETS_DOC), [], ["assets.thumb*"])
        assert "thumbnail" not in out["assets"]
        assert "internal" in out["assets"]

    def test_star_exclusion_drops_all_assets(self):
        out = apply_asset_fields(copy.deepcopy(INDEX_ASSETS_DOC), [], ["assets.*"])
        assert "assets" not in out

    def test_whole_assets_exclusion(self):
        out = apply_asset_fields(copy.deepcopy(INDEX_ASSETS_DOC), [], ["assets"])
        assert "assets" not in out

    def test_missing_es_key_warns_and_drops(self, caplog):
        doc = {"assets": [{"href": "no-name.tif"}]}
        with caplog.at_level(logging.WARNING):
            out = apply_asset_fields(doc, [], [])
        assert out["assets"] == {}
        assert "missing es_key" in caplog.text

    def test_non_dict_entry_warns_and_drops(self, caplog):
        doc = {"assets": ["not-a-dict", {"es_key": "ok", "href": "x"}]}
        with caplog.at_level(logging.WARNING):
            out = apply_asset_fields(doc, [], [])
        assert out["assets"] == {"ok": {"href": "x"}}
        assert "non-object asset entry" in caplog.text

    def test_non_dict_asset_value_survives_field_exclude(self):
        """Malformed asset values (scalar/list) must not crash _drop_nested —
        one bad doc must not fail the whole export."""
        doc = {"assets": {"bad": 42, "list": [1, 2], "ok": {"href": "x"}}}
        out = apply_asset_fields(doc, [], ["assets.bad.href", "assets.*.href"])
        assert out["assets"]["bad"] == 42
        assert out["assets"]["list"] == [1, 2]
        assert "href" not in out["assets"]["ok"]

    def test_glob_into_non_dict_value_no_crash(self):
        doc = {"assets": {"bad": "a-string"}}
        out = apply_asset_fields(doc, [], ["assets.bad.*"])
        assert out["assets"]["bad"] == "a-string"

    def test_bare_assets_combined_with_subpath_drops_all(self):
        """["assets", "assets.internal"] must honor the whole-mapping drop."""
        out = apply_asset_fields(copy.deepcopy(DICT_ASSETS_DOC), [], ["assets", "assets.internal"])
        assert "assets" not in out

    def test_literal_bracket_asset_name(self):
        """Engine simpleMatch treats [ ] as literals — an asset named my[0]
        stays excludable, not a character class."""
        doc = {"assets": {"my[0]": {"href": "x"}, "mya": {"href": "y"}}}
        out = apply_asset_fields(doc, [], ["assets.my[0]"])
        assert "my[0]" not in out["assets"]
        assert "mya" in out["assets"]

    def test_question_mark_is_literal(self):
        """? is not a wildcard under simpleMatch — only * is."""
        doc = {"assets": {"foo1": {"href": "x"}, "foo?": {"href": "y"}}}
        out = apply_asset_fields(doc, [], ["assets.foo?"])
        assert "foo?" not in out["assets"]
        assert "foo1" in out["assets"]

    def test_list_intermediate_traversed(self):
        """Engine _source excludes descend into arrays of objects."""
        doc = {"assets": {"t": {"href": "x", "links": [{"href": "a", "rel": "r"}]}}}
        out = apply_asset_fields(doc, [], ["assets.t.links.href"])
        assert out["assets"]["t"]["links"] == [{"rel": "r"}]

    def test_include_named_asset(self):
        out = apply_asset_fields(copy.deepcopy(DICT_ASSETS_DOC), ["assets.thumbnail"], [])
        assert out["assets"] == {"thumbnail": DICT_ASSETS_DOC["assets"]["thumbnail"]}

    def test_include_named_asset_array_mode(self):
        out = apply_asset_fields(copy.deepcopy(INDEX_ASSETS_DOC), ["assets.thumbnail"], [])
        assert out["assets"] == {"thumbnail": {"href": "http://x/t.png", "type": "image/png"}}

    def test_include_asset_field(self):
        out = apply_asset_fields(copy.deepcopy(DICT_ASSETS_DOC), ["assets.internal.href"], [])
        assert out["assets"] == {"internal": {"href": "s3://private/data.tif"}}

    def test_include_nested_and_merging_paths(self):
        doc = copy.deepcopy(DICT_ASSETS_DOC)
        doc["assets"]["internal"]["auth"] = {"s3": {"secret": "x"}, "public": 1}
        out = apply_asset_fields(
            doc, ["assets.internal.auth.s3", "assets.internal.href"], []
        )
        assert out["assets"] == {
            "internal": {"auth": {"s3": {"secret": "x"}}, "href": "s3://private/data.tif"}
        }

    def test_include_list_elements(self):
        doc = {"assets": {"t": {"links": [{"href": "a", "rel": "r"}, {"other": 1}]}}}
        out = apply_asset_fields(doc, ["assets.t.links.rel"], [])
        assert out["assets"]["t"]["links"] == [{"rel": "r"}]

    def test_include_unmatched_subfield_drops_asset(self):
        """Engine prunes include branches that match nothing."""
        out = apply_asset_fields(copy.deepcopy(DICT_ASSETS_DOC), ["assets.internal.nope"], [])
        assert out["assets"] == {}

    def test_include_then_exclude_order(self):
        """Engine order: includes select first, excludes apply to the result."""
        out = apply_asset_fields(
            copy.deepcopy(DICT_ASSETS_DOC), ["assets.*"], ["assets.internal.href"]
        )
        assert out["assets"]["internal"] == {"type": "image/tiff"}
        assert "href" in out["assets"]["thumbnail"]


class TestIgnoreUnavailable:
    """Missing collections resolve to aliases — the transport must pass
    ignore_unavailable so a nonexistent index can't fail the export."""

    def _mock_resp(self, payload):
        resp = MagicMock()
        resp.json.return_value = payload
        resp.raise_for_status.return_value = None
        return resp

    async def test_count_sends_ignore_unavailable(self):
        db = DBClient(Settings())
        db.client = AsyncMock()
        db.client.post.return_value = self._mock_resp({"count": 3})
        assert await db.count(["items-a", "items-nope"], {"match_all": {}}) == 3
        _, kwargs = db.client.post.call_args
        assert kwargs["params"]["ignore_unavailable"] == "true"

    async def test_open_pit_sends_ignore_unavailable_both_flavors(self):
        for flavor, pit_key, path in (
            ("elasticsearch", "id", "/_pit"),
            ("opensearch", "pit_id", "/_search/point_in_time"),
        ):
            db = DBClient(Settings(db_flavor=flavor))
            db.flavor = flavor
            db.client = AsyncMock()
            db.client.post.return_value = self._mock_resp({pit_key: "pid"})
            await db.open_pit(["items-a"], "1m")
            args, kwargs = db.client.post.call_args
            assert path in args[0]
            assert kwargs["params"]["ignore_unavailable"] == "true"
