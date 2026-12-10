from scripts.setup_metabase import items


def test_items_accepts_bare_list():
    assert items([{"id": 1}]) == [{"id": 1}]


def test_items_accepts_data_envelope():
    # GET /api/database returns {"data": [...]} in Metabase v0.65; treating
    # it as a bare list is what created a duplicate database on re-runs.
    assert items({"data": [{"id": 2}]}) == [{"id": 2}]


def test_items_rejects_other_shapes():
    assert items({"id": 3}) == []
    assert items(None) == []
    assert items("nope") == []
