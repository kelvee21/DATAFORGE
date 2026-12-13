"""Generate synthetic sales rows and upload the CSV to MinIO (bucket raw/).

One row is a dict with exactly these keys:

    order_id    str   seeded uuid4, unique per row
    order_date  str   YYYY-MM-DD inside the fixed 2026 window
    customer_id str   e.g. "CUST-0001"
    product     str   from the catalog below
    category    str   from the catalog below
    quantity    int   units sold
    unit_price  float price of one unit, 2 decimal places

CLI:
    python -m data_generator.generate_sales --rows 1000 --seed 42 --bad-rate 0.02

With no --output the CSV is uploaded to MinIO and the object key is
printed; with --output PATH it is written to a local file instead (for
tests and inspecting the data). A share of the rows (--bad-rate) is made
intentionally invalid -- zero quantity, negative price, missing product,
malformed date -- so the pipeline's cleaning and reject counting can be
demonstrated. Same seed always gives the same rows.
"""

from __future__ import annotations

import argparse
import csv
import io
import random
import sys
import uuid
from datetime import UTC, date, datetime, timedelta
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from include.config import MINIO_BUCKET_RAW

COLUMNS = [
    "order_id",
    "order_date",
    "customer_id",
    "product",
    "category",
    "quantity",
    "unit_price",
]

# (product, category, base price). Deliberately small: the catalog is data,
# not logic, so the reviewer can see every value the generator can emit.
CATALOG = [
    ("Notebook", "Stationery", 4.50),
    ("Ballpoint Pen", "Stationery", 1.20),
    ("Desk Lamp", "Home", 24.99),
    ("Coffee Mug", "Home", 9.75),
    ("Mechanical Keyboard", "Electronics", 59.99),
    ("USB-C Cable", "Electronics", 12.49),
    ("Wireless Mouse", "Electronics", 29.99),
    ("A5 Planner", "Stationery", 14.25),
    ("Water Bottle", "Home", 11.99),
    ("Headphones", "Electronics", 79.99),
    ("Yoga Mat", "Sports", 21.50),
    ("Dumbbell 5kg", "Sports", 34.00),
]

CUSTOMER_COUNT = 50
WINDOW_START = date(2026, 1, 1)
WINDOW_DAYS = 365


def make_row(rng: random.Random, uuid_rng: random.Random, customer_ids: list[str]) -> dict[str, object]:
    product, category, base_price = CATALOG[rng.randrange(len(CATALOG))]
    sale_date = WINDOW_START + timedelta(days=rng.randrange(WINDOW_DAYS))
    return {
        "order_id": str(uuid.UUID(int=uuid_rng.getrandbits(128), version=4)),
        "order_date": sale_date.isoformat(),
        "customer_id": customer_ids[rng.randrange(len(customer_ids))],
        "product": product,
        "category": category,
        "quantity": rng.randint(1, 5),
        "unit_price": round(base_price * rng.uniform(0.9, 1.1), 2),
    }


def break_row(rng: random.Random, row: dict[str, object]) -> None:
    """Mutate one row into one of the four documented bad-row kinds."""
    kind = rng.randrange(4)
    if kind == 0:
        row["quantity"] = 0
    elif kind == 1:
        row["unit_price"] = -round(float(row["unit_price"]), 2)  # negative price
    elif kind == 2:
        row["product"] = ""
    else:
        row["order_date"] = "not-a-date"


def generate_rows(rows: int, seed: int, bad_rate: float) -> list[dict[str, object]]:
    """`rows` sales rows. Deterministic for a given seed (unit-tested)."""
    rng = random.Random(seed)
    uuid_rng = random.Random(seed ^ 0x5EED)
    customer_ids = [f"CUST-{i:04d}" for i in range(1, CUSTOMER_COUNT + 1)]
    out: list[dict[str, object]] = []
    for _ in range(rows):
        row = make_row(rng, uuid_rng, customer_ids)
        if rng.random() < bad_rate:
            break_row(rng, row)
        out.append(row)
    return out


def rows_to_csv(rows: list[dict[str, object]]) -> str:
    buffer = io.StringIO()
    writer = csv.DictWriter(buffer, fieldnames=COLUMNS, lineterminator="\n")
    writer.writeheader()
    writer.writerows(rows)  # type: ignore[arg-type]
    return buffer.getvalue()


def object_key(seed: int, now: datetime | None = None) -> str:
    """Unique raw/ key: sales_seed<seed>_<UTC time to the microsecond>_<8 hex>.csv.

    The timestamp keeps keys in upload order when sorted; the random
    suffix makes two uploads in the same microsecond (or from two
    machines) distinct. The pipeline treats a key it has already loaded
    as done, so a key collision would silently skip the second file.
    """
    stamp = (now or datetime.now(UTC)).strftime("%Y%m%dT%H%M%S%f")
    return f"sales_seed{seed}_{stamp}_{uuid.uuid4().hex[:8]}.csv"


def upload_csv(text: str, key: str) -> str:
    """PUT the CSV to MinIO raw/. The shared client factory is imported
    here (it imports boto3) so the pure generation functions and their
    tests need no boto3 installed."""
    from include.minio_client import get_minio_client

    client = get_minio_client()
    client.put_object(
        Bucket=MINIO_BUCKET_RAW,
        Key=key,
        Body=text.encode("utf-8"),
        ContentType="text/csv",
    )
    return key


def main(argv: list[str] | None = None) -> None:
    ap = argparse.ArgumentParser(description="generate fake sales rows and upload to MinIO")
    ap.add_argument("--rows", type=int, default=1000)
    ap.add_argument("--seed", type=int, default=42)
    ap.add_argument("--bad-rate", type=float, default=0.02)
    ap.add_argument("--output", type=Path, default=None, help="write locally instead of uploading")
    args = ap.parse_args(argv)

    text = rows_to_csv(generate_rows(args.rows, args.seed, args.bad_rate))
    if args.output is not None:
        args.output.write_text(text, encoding="utf-8")
        print(f"wrote {args.rows} rows to {args.output}", file=sys.stderr)
        return

    key = upload_csv(text, object_key(args.seed))
    print(f"uploaded {args.rows} rows to s3://{MINIO_BUCKET_RAW}/{key}")


if __name__ == "__main__":
    main()
