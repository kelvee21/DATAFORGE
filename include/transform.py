"""Clean and validate one sales CSV. Pure pandas, no Airflow or MinIO imports,
so the tests can feed it rows directly.

One function per step. `clean_sales` returns the valid rows plus the counts
and the rejected rows with a `reason` each; rows that fail a rule are
dropped and counted as rejected, never silently kept. The DAG turns the
rejected share into the MAX_REJECTED_RATIO gate.

The rules live in one list in `reject_reasons`; a row is valid exactly
when it gets no reason, so validity and reasons can never disagree. The list mirrors
every constraint the `analytics.fact_sales` table enforces (UUID key,
NOT NULL, VARCHAR lengths, CHECKs, INTEGER quantity): a row that passes
here cannot make the database reject the file's transaction.
"""

from __future__ import annotations

import io
from dataclasses import dataclass, field
from uuid import UUID

import numpy as np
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
# VARCHAR sizes of the same columns in fact_sales.
MAX_LENGTHS = {"customer_id": 20, "product": 100, "category": 50}
DATE_FORMAT = "%Y-%m-%d"
CANONICAL_UUID = r"[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}"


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


def canonical_uuid(value: str) -> str | None:
    """'' stays '' (missing); a valid UUID in any accepted spelling becomes
    its canonical lower-case form (so the pandas de-duplication agrees with
    Postgres' UUID equality); anything else becomes None (not a UUID)."""
    if value == "":
        return ""
    try:
        return str(UUID(value))
    except ValueError:
        return None


def cast_types(df: pd.DataFrame) -> pd.DataFrame:
    """Text -> real types. Errors become nulls (counted as rejects later),
    they never raise here, so one bad cell cannot kill the whole file."""
    out = df.copy()
    for column in TEXT_COLUMNS:
        out[column] = out[column].astype(str).str.strip()
    # Fast path: ids already in canonical form (once lower-cased) need no
    # parsing; only the rare other spellings and junk go through UUID().
    ids = out["order_id"].str.lower()
    odd = ids.ne("") & ~ids.str.fullmatch(CANONICAL_UUID)
    ids[odd] = ids[odd].map(canonical_uuid)
    out["order_id"] = ids
    out["order_date"] = pd.to_datetime(
        out["order_date"], format=DATE_FORMAT, errors="coerce"
    ).dt.date
    out["quantity"] = pd.to_numeric(out["quantity"], errors="coerce")
    out["unit_price"] = pd.to_numeric(out["unit_price"], errors="coerce")
    return out


def reject_reasons(typed: pd.DataFrame) -> pd.Series:
    """The first contract rule each row breaks ('' = valid), in priority
    order; a repeat of an earlier valid order_id is judged last."""
    quantity = typed["quantity"]
    price = typed["unit_price"]
    rules = [
        ("order_id: missing", typed["order_id"].eq("")),
        ("order_id: not a UUID", typed["order_id"].isna()),
        ("customer_id: missing", typed["customer_id"].eq("")),
        ("product: missing", typed["product"].eq("")),
        ("category: missing", typed["category"].eq("")),
    ]
    rules += [
        (f"{column}: longer than {limit} characters", typed[column].str.len().gt(limit))
        for column, limit in MAX_LENGTHS.items()
    ]
    rules += [
        ("order_date: unparseable", typed["order_date"].isna()),
        ("quantity: must be > 0", quantity.isna() | (quantity <= 0)),
        # 2.5 units would otherwise be truncated to 2 by the int cast.
        ("quantity: must be a whole number", (quantity % 1).ne(0)),
        ("unit_price: must be >= 0", price.isna() | (price < 0)),
        ("unit_price: must be finite", ~np.isfinite(price.fillna(0))),
    ]

    # np.select takes the first rule that matches, in list order.
    reasons = pd.Series(
        np.select(
            [failing.fillna(True).to_numpy(dtype=bool) for _, failing in rules],
            [reason for reason, _ in rules],
            default="",
        ),
        index=typed.index,
        dtype=object,
    )
    # Only rows that passed every rule compete for an order_id, so an
    # invalid row can never shadow a later valid one.
    passed = typed.loc[reasons.eq(""), "order_id"]
    reasons[passed.index[passed.duplicated(keep="first")]] = "order_id: duplicate"
    return reasons


def clean_sales(df: pd.DataFrame) -> CleanResult:
    """Validate the required columns, cast, reject bad and duplicate rows
    (first valid occurrence of an order_id wins), and compute revenue."""
    check_required_columns(df)
    typed = cast_types(df)
    reasons = reject_reasons(typed)
    ok = reasons.eq("")
    valid = typed[ok].copy()

    valid["quantity"] = valid["quantity"].astype(int)
    valid["unit_price"] = valid["unit_price"].round(2)
    valid["revenue"] = (valid["quantity"] * valid["unit_price"]).round(2)
    valid = valid[OUTPUT_COLUMNS].reset_index(drop=True)

    rejects = typed[~ok].assign(reason=reasons[~ok])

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
