from sfeos_exporter.db import normalize_source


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
