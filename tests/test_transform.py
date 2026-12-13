import io

import pandas as pd
import pytest

from include.transform import (
    CleanResult,
    clean_sales,
    exceeds_reject_ratio,
    read_sales_csv,
)

HEADER = "order_id,order_date,customer_id,product,category,quantity,unit_price\n"

# fact_sales.order_id is a UUID column, so test ids must be real UUIDs.
ID_1 = "00000000-0000-4000-8000-000000000001"
ID_2 = "00000000-0000-4000-8000-000000000002"
ID_3 = "00000000-0000-4000-8000-000000000003"
ID_4 = "00000000-0000-4000-8000-000000000004"
ID_5 = "00000000-0000-4000-8000-000000000005"


def csv_bytes(rows: str) -> bytes:
    return (HEADER + rows).encode()


def clean(rows: str) -> CleanResult:
    return clean_sales(read_sales_csv(csv_bytes(rows)))


def test_clean_keeps_valid_rows_and_computes_revenue():
    result = clean(f"{ID_1},2026-01-05,CUST-0001,Notebook,Stationery,3,4.50\n")
    assert result.input_rows == 1
    assert result.rejected_rows == 0
    row = result.valid.iloc[0]
    assert row["quantity"] == 3
    assert row["unit_price"] == 4.50
    assert row["revenue"] == 13.50


def test_clean_rejects_each_generator_bad_row_kind():
    result = clean(
        f"{ID_1},2026-01-05,CUST-0001,Notebook,Stationery,0,4.50\n"
        f"{ID_2},2026-01-05,CUST-0001,Notebook,Stationery,1,-1.00\n"
        f"{ID_3},not-a-date,CUST-0001,Notebook,Stationery,1,4.50\n"
        f"{ID_4},2026-01-05,CUST-0001,,Stationery,1,4.50\n"
        f"{ID_5},2026-01-05,CUST-0001,Notebook,Stationery,2,4.50\n"
    )
    assert result.input_rows == 5
    assert result.rejected_rows == 4
    assert list(result.valid["order_id"]) == [ID_5]
    # Every rejected row carries the first contract rule it broke.
    assert set(result.rejects["reason"]) == {
        "quantity: must be > 0",
        "unit_price: must be >= 0",
        "order_date: unparseable",
        "product: missing",
    }


def test_clean_rejects_what_the_database_would_refuse():
    # Each of these used to pass cleaning and then either fail the whole
    # file's INSERT (bad UUID, over-long text, infinite price) or be
    # silently altered (2.5 units truncated to 2 by the int cast).
    long_product = "P" * 101
    result = clean(
        f"o1,2026-01-05,CUST-0001,Notebook,Stationery,1,4.50\n"
        f"{ID_1},2026-01-05,CUST-0001,Notebook,Stationery,2.5,4.50\n"
        f"{ID_2},2026-01-05,CUST-0001,Notebook,Stationery,1,inf\n"
        f"{ID_3},2026-01-05,CUST-0001,{long_product},Stationery,1,4.50\n"
        f"{ID_4},05/01/2026,CUST-0001,Notebook,Stationery,1,4.50\n"
        f"{ID_5},2026-01-05,CUST-0001,Notebook,Stationery,1,4.50\n"
    )
    assert list(result.valid["order_id"]) == [ID_5]
    assert list(result.rejects["reason"]) == [
        "order_id: not a UUID",
        "quantity: must be a whole number",
        "unit_price: must be finite",
        "product: longer than 100 characters",
        "order_date: unparseable",
    ]


def test_clean_accepts_whole_number_written_as_decimal():
    result = clean(f"{ID_1},2026-01-05,CUST-0001,Notebook,Stationery,2.0,4.50\n")
    assert result.rejected_rows == 0
    assert result.valid.iloc[0]["quantity"] == 2


def test_clean_deduplicates_on_order_id():
    result = clean(
        f"{ID_1},2026-01-05,CUST-0001,Notebook,Stationery,1,4.50\n"
        f"{ID_1},2026-01-06,CUST-0002,Desk Lamp,Home,9,24.99\n"
    )
    assert len(result.valid) == 1
    assert result.valid.iloc[0]["product"] == "Notebook"
    assert result.rejected_rows == 1
    assert list(result.rejects["reason"]) == ["order_id: duplicate"]


def test_clean_deduplicates_uuid_spellings_like_postgres_does():
    # Postgres treats these as the same UUID; pandas must too, or the
    # second row is "loaded" by pandas and silently skipped by ON CONFLICT.
    result = clean(
        f"{ID_1},2026-01-05,CUST-0001,Notebook,Stationery,1,4.50\n"
        f"{ID_1.upper()},2026-01-06,CUST-0002,Desk Lamp,Home,1,24.99\n"
    )
    assert len(result.valid) == 1
    assert list(result.rejects["reason"]) == ["order_id: duplicate"]


def test_invalid_row_does_not_make_a_later_valid_row_a_duplicate():
    # The first row breaks a rule; the second, with the same id, is the
    # first valid one, so it loads and is not also listed as a reject.
    result = clean(
        f"{ID_1},2026-01-05,CUST-0001,Notebook,Stationery,0,4.50\n"
        f"{ID_1},2026-01-06,CUST-0002,Desk Lamp,Home,1,24.99\n"
    )
    assert list(result.valid["product"]) == ["Desk Lamp"]
    assert result.rejected_rows == 1
    assert list(result.rejects["reason"]) == ["quantity: must be > 0"]


def test_clean_fails_on_missing_required_column():
    df = pd.read_csv(io.BytesIO(b"order_id,product\no1,Notebook\n"), dtype=str)
    with pytest.raises(ValueError, match="Missing required columns"):
        clean_sales(df)


def _result(input_rows: int, rejected_rows: int) -> CleanResult:
    return CleanResult(valid=pd.DataFrame(), input_rows=input_rows, rejected_rows=rejected_rows)


def test_reject_gate_trips_above_the_limit():
    # 9 of 500 (the seeded default) is 1.8% and loads; 10% must fail.
    assert not exceeds_reject_ratio(_result(500, 9), max_ratio=0.05)
    assert exceeds_reject_ratio(_result(500, 50), max_ratio=0.05)


def test_reject_gate_boundary_is_strictly_above():
    # Exactly 5% does not trip the gate (the DAG only fails *above* it).
    assert not exceeds_reject_ratio(_result(100, 5), max_ratio=0.05)
    assert exceeds_reject_ratio(_result(100, 6), max_ratio=0.05)


def test_reject_gate_ignores_empty_files():
    assert not exceeds_reject_ratio(_result(0, 0), max_ratio=0.05)
