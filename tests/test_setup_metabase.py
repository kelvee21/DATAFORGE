from metabase.setup_metabase import items, load_cards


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


def test_load_cards_parses_queries_sql():
    # queries.sql is the single source for card SQL/display/layout.
    cards = load_cards()
    assert [card["name"] for card in cards] == [
        "Total revenue",
        "Average order value",
        "Revenue trend",
        "Revenue by category",
        "Top products",
    ]
    assert [card["display"] for card in cards] == ["scalar", "scalar", "line", "bar", "table"]
    assert all(card["query"].upper().startswith("SELECT") for card in cards)
    assert all(card["size_x"] > 0 and card["size_y"] > 0 for card in cards)
