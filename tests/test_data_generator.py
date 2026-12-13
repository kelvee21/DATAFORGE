import re
from datetime import UTC, datetime

from data_generator.generate_sales import COLUMNS, generate_rows, object_key, rows_to_csv


def test_same_seed_gives_same_rows():
    first = generate_rows(rows=50, seed=42, bad_rate=0.0)
    second = generate_rows(rows=50, seed=42, bad_rate=0.0)
    assert first == second


def test_different_seed_gives_different_rows():
    first = generate_rows(rows=50, seed=42, bad_rate=0.0)
    second = generate_rows(rows=50, seed=43, bad_rate=0.0)
    assert first != second


def test_rows_have_exactly_the_documented_columns():
    for row in generate_rows(rows=20, seed=7, bad_rate=0.0):
        assert list(row.keys()) == COLUMNS
        assert row["quantity"] >= 1
        assert row["unit_price"] >= 0
        assert row["product"] != ""
        assert len(row["order_date"]) == 10


def test_bad_rate_produces_some_invalid_rows():
    rows = generate_rows(rows=200, seed=42, bad_rate=0.2)
    invalid = [
        row
        for row in rows
        if row["quantity"] <= 0 or row["unit_price"] < 0 or row["product"] == "" or row["order_date"] == "not-a-date"
    ]
    assert 0 < len(invalid) < len(rows)


def test_csv_round_trips_through_header():
    text = rows_to_csv(generate_rows(rows=5, seed=1, bad_rate=0.0))
    assert text.splitlines()[0] == ",".join(COLUMNS)
    assert len(text.splitlines()) == 6


def test_object_key_format():
    key = object_key(45, datetime(2026, 12, 13, 9, 5, 7, 123456, tzinfo=UTC))
    assert re.fullmatch(r"sales_seed45_20261213T090507123456_[0-9a-f]{8}\.csv", key)


def test_object_keys_are_unique_within_the_same_instant():
    # Same seed, same timestamp: the random suffix must still separate them,
    # or the pipeline would treat the second upload as already loaded.
    now = datetime(2026, 12, 13, tzinfo=UTC)
    assert len({object_key(7, now) for _ in range(50)}) == 50
