import pandas as pd
import pytest

from include.transform import clean_sales, read_sales_csv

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


def test_clean_fails_on_missing_required_column():
    import io

    df = pd.read_csv(io.BytesIO(b"order_id,product\no1,Notebook\n"), dtype=str)
    with pytest.raises(ValueError, match="Missing required columns"):
        clean_sales(df)
