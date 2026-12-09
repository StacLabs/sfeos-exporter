import copy

from sfeos_exporter.config import Settings
from sfeos_exporter.db import DBClient, normalize_source, reshape_index_assets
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


INDEX_ASSETS_DOC = {
    "id": "a",
    "assets": [
        {"es_key": "thumbnail", "href": "http://x/t.png", "type": "image/png"},
        {"es_key": "internal", "href": "s3://private/data.tif", "type": "image/tiff"},
    ],
}


class TestReshapeIndexAssets:
    def test_dict_assets_untouched(self):
        doc = {"id": "a", "assets": {"t": {"href": "x"}}}
        assert reshape_index_assets(doc, [])["assets"] == {"t": {"href": "x"}}

    def test_array_reshaped_to_stac_dict(self):
        out = reshape_index_assets(copy.deepcopy(INDEX_ASSETS_DOC), [])
        assert out["assets"] == {
            "thumbnail": {"href": "http://x/t.png", "type": "image/png"},
            "internal": {"href": "s3://private/data.tif", "type": "image/tiff"},
        }

    def test_named_asset_excluded_post_reshape(self):
        """assets.NAME paths can't match at the engine in array mode — the
        name lives in a value — so the reshape must apply them itself."""
        out = reshape_index_assets(copy.deepcopy(INDEX_ASSETS_DOC), ["assets.internal"])
        assert "internal" not in out["assets"]
        assert "thumbnail" in out["assets"]

    def test_asset_field_excluded_post_reshape(self):
        out = reshape_index_assets(copy.deepcopy(INDEX_ASSETS_DOC), ["assets.internal.href"])
        assert "href" not in out["assets"]["internal"]
        assert out["assets"]["internal"]["type"] == "image/tiff"

    def test_whole_assets_exclusion(self):
        out = reshape_index_assets(copy.deepcopy(INDEX_ASSETS_DOC), ["assets"])
        assert "assets" not in out
