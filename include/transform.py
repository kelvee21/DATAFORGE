"""Clean and validate one sales CSV. Pure pandas, no Airflow or MinIO imports,
so the tests can feed it rows directly (the Real-Time-Customer cleaning style).

One function per step. `clean_sales` returns the valid rows plus the counts
and the rejected rows with a `reason` each (the lecture demo's contract
style); rows that fail a rule are dropped and counted as rejected, never
silently kept. The DAG turns the rejected share into the
MAX_REJECTED_RATIO gate.
"""

from __future__ import annotations

import io
from dataclasses import dataclass, field

import pandas as pd

from include.config import REQUIRED_COLUMNS

TEXT_COLUMNS = ["order_id", "customer_id", "product", "category"]
OUTPUT_COLUMNS = [
    "order_id",
    "order_date",
    "customer_id",
    "product",
    "category",
    "quantity",
    "unit_price",
    "revenue",
]


@dataclass(frozen=True)
class CleanResult:
    valid: pd.DataFrame
    input_rows: int
    rejected_rows: int
    # Rejected rows (typed, as read) plus a `reason` column naming the
    # first contract rule each row broke. Logged by the DAG, not loaded.
    rejects: pd.DataFrame = field(default_factory=pd.DataFrame)


def read_sales_csv(raw: bytes) -> pd.DataFrame:
    """CSV bytes from MinIO -> DataFrame of strings (typing happens in clean)."""
    return pd.read_csv(io.BytesIO(raw), dtype=str, keep_default_na=False)


def check_required_columns(df: pd.DataFrame) -> None:
    missing = [column for column in REQUIRED_COLUMNS if column not in df.columns]
    if missing:
        raise ValueError(f"Missing required columns: {missing}")


def cast_types(df: pd.DataFrame) -> pd.DataFrame:
    """Text -> real types. Errors become nulls (counted as rejects later),
    they never raise here, so one bad cell cannot kill the whole file."""
    out = df.copy()
    for column in TEXT_COLUMNS:
        out[column] = out[column].astype(str).str.strip()
    out["order_date"] = pd.to_datetime(out["order_date"], errors="coerce").dt.date
    out["quantity"] = pd.to_numeric(out["quantity"], errors="coerce")
    out["unit_price"] = pd.to_numeric(out["unit_price"], errors="coerce")
    return out


def is_valid(typed: pd.DataFrame) -> pd.Series:
    """The same rules the fact_sales table has as CHECK constraints."""
    return (
        typed["order_id"].ne("")
        & typed["order_date"].notna()
        & typed["customer_id"].ne("")
        & typed["product"].ne("")
        & typed["category"].ne("")
        & typed["quantity"].notna()
        & (typed["quantity"] > 0)
        & typed["unit_price"].notna()
        & (typed["unit_price"] >= 0)
    )


def reject_reasons(typed: pd.DataFrame, valid_mask: pd.Series) -> pd.Series:
    """First failing contract rule per rejected row, lecture-demo style
    (`product: missing`, `quantity: must be > 0`, ...). Priority order is
    the order of `checks` below; duplicates are judged last."""
    reasons = pd.Series("", index=typed.index, dtype=object)
    checks = [
        ("order_id: missing", typed["order_id"].eq("")),
        ("customer_id: missing", typed["customer_id"].eq("")),
        ("product: missing", typed["product"].eq("")),
        ("category: missing", typed["category"].eq("")),
        ("order_date: unparseable", typed["order_date"].isna()),
        ("quantity: must be > 0", typed["quantity"].isna() | (typed["quantity"] <= 0)),
        ("unit_price: must be >= 0", typed["unit_price"].isna() | (typed["unit_price"] < 0)),
    ]
    for reason, failing in checks:
        reasons[(reasons == "") & failing] = reason
    duplicates = valid_mask & typed["order_id"].duplicated(keep="first")
    reasons[(reasons == "") & duplicates] = "order_id: duplicate"
    return reasons


def clean_sales(df: pd.DataFrame) -> CleanResult:
    """Validate the required columns, cast, drop bad rows, de-duplicate on
    order_id (first occurrence wins), and compute revenue."""
    check_required_columns(df)
    typed = cast_types(df)
    mask = is_valid(typed)
    reasons = reject_reasons(typed, mask)
    valid = typed[mask].copy()
    valid = valid.drop_duplicates(subset=["order_id"], keep="first")

    valid["quantity"] = valid["quantity"].astype(int)
    valid["unit_price"] = valid["unit_price"].round(2)
    valid["revenue"] = (valid["quantity"] * valid["unit_price"]).round(2)
    valid = valid[OUTPUT_COLUMNS].reset_index(drop=True)

    rejects = typed[reasons.ne("")].copy()
    rejects["reason"] = reasons[reasons.ne("")]

    return CleanResult(
        valid=valid,
        input_rows=len(df),
        rejected_rows=len(df) - len(valid),
        rejects=rejects.reset_index(drop=True),
    )


def exceeds_reject_ratio(result: CleanResult, max_ratio: float) -> bool:
    """True when the rejected share is above the limit. Empty files never
    trip the gate. Kept here (not in the DAG) so the rule is unit-tested
    without Airflow; clean_and_load is the only caller."""
    return bool(result.input_rows) and result.rejected_rows / result.input_rows > max_ratio
