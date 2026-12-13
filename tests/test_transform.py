import pandas as pd
import pytest

from include.transform import (
    CleanResult,
    clean_sales,
    exceeds_reject_ratio,
    read_sales_csv,
)

HEADER = "order_id,order_date,customer_id,product,category,quantity,unit_price\n"


def csv_bytes(rows: str) -> bytes:
    return (HEADER + rows).encode()


def test_clean_keeps_valid_rows_and_computes_revenue():
    result = clean_sales(
        read_sales_csv(csv_bytes("o1,2026-01-05,CUST-0001,Notebook,Stationery,3,4.50\n"))
    )
    assert result.input_rows == 1
    assert result.rejected_rows == 0
    row = result.valid.iloc[0]
    assert row["quantity"] == 3
    assert row["unit_price"] == 4.50
    assert row["revenue"] == 13.50


def test_clean_rejects_each_bad_row_kind():
    result = clean_sales(
        read_sales_csv(
            csv_bytes(
                "bad-qty,2026-01-05,CUST-0001,Notebook,Stationery,0,4.50\n"
                "bad-price,2026-01-05,CUST-0001,Notebook,Stationery,1,-1.00\n"
                "bad-date,not-a-date,CUST-0001,Notebook,Stationery,1,4.50\n"
                "bad-product,2026-01-05,CUST-0001,,Stationery,1,4.50\n"
                "good,2026-01-05,CUST-0001,Notebook,Stationery,2,4.50\n"
            )
        )
    )
    assert result.input_rows == 5
    assert result.rejected_rows == 4
    assert list(result.valid["order_id"]) == ["good"]
    # Every rejected row carries the first contract rule it broke.
    assert set(result.rejects["reason"]) == {
        "quantity: must be > 0",
        "unit_price: must be >= 0",
        "order_date: unparseable",
        "product: missing",
    }


def test_clean_deduplicates_on_order_id():
    result = clean_sales(
        read_sales_csv(
            csv_bytes(
                "dup,2026-01-05,CUST-0001,Notebook,Stationery,1,4.50\n"
                "dup,2026-01-06,CUST-0002,Desk Lamp,Home,9,24.99\n"
            )
        )
    )
    assert len(result.valid) == 1
    assert result.valid.iloc[0]["product"] == "Notebook"
    assert result.rejected_rows == 1
    assert list(result.rejects["reason"]) == ["order_id: duplicate"]


def test_clean_fails_on_missing_required_column():
    import io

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
