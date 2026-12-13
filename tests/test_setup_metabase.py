import re

from include.config import ANALYTICS_SQL
from metabase.setup_metabase import card_needs_update, card_sql, first_value, items, load_cards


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
        "Orders",
        "Average order value",
        "Monthly revenue trend",
        "Revenue by category",
        "Top products",
    ]
    assert [card["display"] for card in cards] == [
        "scalar",
        "scalar",
        "scalar",
        "line",
        "bar",
        "table",
    ]
    assert all(card["query"].upper().startswith("SELECT") for card in cards)
    assert all(card["size_x"] > 0 and card["size_y"] > 0 for card in cards)
    # 24-column grid: no card spills past the right edge.
    assert all(card["col"] + card["size_x"] <= 24 for card in cards)


def test_every_card_reads_a_view_defined_in_the_ddl():
    # One definition per KPI: cards read the views, never fact_sales directly.
    ddl = ANALYTICS_SQL.read_text(encoding="utf-8")
    views = set(re.findall(r"CREATE OR REPLACE VIEW (analytics\.vw_\w+)", ddl))
    for card in load_cards():
        used = set(re.findall(r"analytics\.\w+", card["query"]))
        assert used, card["name"]
        assert used <= views, f"{card['name']} reads {used - views}"


SPEC = {"display": "scalar", "query": "SELECT 1"}


def test_card_sql_reads_legacy_and_mbql5_shapes():
    legacy = {"dataset_query": {"type": "native", "native": {"query": "SELECT 1"}}}
    mbql5 = {"dataset_query": {"stages": [{"lib/type": "mbql.stage/native", "native": "SELECT 1"}]}}
    assert card_sql(legacy) == "SELECT 1"
    assert card_sql(mbql5) == "SELECT 1"
    assert card_sql({"dataset_query": {"type": "query"}}) is None
    assert card_sql({}) is None


def test_card_needs_update_only_on_drift():
    same = {"display": "scalar", "dataset_query": {"native": {"query": "SELECT 1\n"}}}
    assert not card_needs_update(same, SPEC)
    assert card_needs_update({**same, "display": "bar"}, SPEC)
    assert card_needs_update({"display": "scalar", "dataset_query": {"native": {"query": "SELECT 2"}}}, SPEC)
    assert card_needs_update({"display": "scalar"}, SPEC)  # unreadable query: rewrite it


def test_first_value_reads_scalar_result():
    assert first_value({"data": {"rows": [[123.45, 7]]}}) == 123.45
    assert first_value({"data": {"rows": []}}) is None
    assert first_value({}) is None
