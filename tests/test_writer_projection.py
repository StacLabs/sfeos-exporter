"""fields.exclude/normalization can drop id/geometry/assets/links from the
staged NDJSON entirely — the writer projections must bind only columns that
exist (issue #13: Binder Error -> ExportFailed/502)."""

import duckdb
import orjson
from pyogrio.raw import read as read_fgb

from sfeos_exporter.config import Settings
from sfeos_exporter.writer import ExportWriter

DOC = {
    "type": "Feature",
    "stac_version": "1.0.0",
    "id": "item-1",
    "geometry": {"type": "Point", "coordinates": [0, 0]},
    "bbox": [0, 0, 0, 0],
    "properties": {"datetime": "2026-01-01T00:00:00Z"},
    "links": [{"rel": "self", "href": "http://example/item-1"}],
    "assets": {"thumbnail": {"href": "http://x/t.png"}},
}


def _stage(tmp_path, doc):
    stage = tmp_path / "stage.ndjson"
    stage.write_bytes(orjson.dumps(doc) + b"\n")
    return stage


def _fgb_fields(path):
    meta, _, _, values = read_fgb(path)
    return set(meta["fields"]), len(values[0]) if len(values) else 0


class TestFgbProjection:
    def test_missing_assets_and_links(self, tmp_path):
        """exclude=["assets","links"] stage — projection must skip them."""
        doc = {k: v for k, v in DOC.items() if k not in ("assets", "links")}
        out = tmp_path / "out.fgb"
        ExportWriter(Settings(export_dir=str(tmp_path)))._build_fgb(_stage(tmp_path, doc), out, "a" * 64)

        fields, rows = _fgb_fields(out)
        assert rows == 1
        assert "assets_json" not in fields
        assert "links_json" not in fields
        assert "id" in fields

    def test_missing_geometry_writes_attribute_only_layer(self, tmp_path):
        """exclude=["geometry"] stage — no geometry column, no spatial index."""
        doc = {k: v for k, v in DOC.items() if k != "geometry"}
        out = tmp_path / "out.fgb"
        ExportWriter(Settings(export_dir=str(tmp_path)))._build_fgb(_stage(tmp_path, doc), out, "a" * 64)

        fields, rows = _fgb_fields(out)
        assert rows == 1
        assert "assets_json" in fields
        assert "links_json" in fields

    def test_missing_id(self, tmp_path):
        doc = {k: v for k, v in DOC.items() if k != "id"}
        out = tmp_path / "out.fgb"
        ExportWriter(Settings(export_dir=str(tmp_path)))._build_fgb(_stage(tmp_path, doc), out, "a" * 64)

        fields, rows = _fgb_fields(out)
        assert rows == 1
        assert "id" not in fields

    def test_full_doc_unchanged(self, tmp_path):
        out = tmp_path / "out.fgb"
        ExportWriter(Settings(export_dir=str(tmp_path)))._build_fgb(_stage(tmp_path, DOC), out, "a" * 64)

        fields, rows = _fgb_fields(out)
        assert rows == 1
        assert {"id", "assets_json", "links_json"} <= fields


class TestParquetProjection:
    def test_missing_geometry(self, tmp_path):
        """exclude=["geometry"] stage — SELECT * only, no geometry column."""
        doc = {k: v for k, v in DOC.items() if k != "geometry"}
        out = tmp_path / "out.parquet"
        ExportWriter(Settings(export_dir=str(tmp_path)))._build_parquet(_stage(tmp_path, doc), out, "a" * 64)

        con = duckdb.connect()
        cols = {r[0] for r in con.execute("DESCRIBE SELECT * FROM read_parquet(?)", [str(out)]).fetchall()}
        rows = con.execute("SELECT count(*) FROM read_parquet(?)", [str(out)]).fetchone()[0]
        con.close()
        assert rows == 1
        assert "geometry" not in cols
        assert "assets" in cols

    def test_full_doc_unchanged(self, tmp_path):
        out = tmp_path / "out.parquet"
        ExportWriter(Settings(export_dir=str(tmp_path)))._build_parquet(_stage(tmp_path, DOC), out, "a" * 64)

        con = duckdb.connect()
        cols = {r[0] for r in con.execute("DESCRIBE SELECT * FROM read_parquet(?)", [str(out)]).fetchall()}
        con.close()
        assert "geometry" in cols
