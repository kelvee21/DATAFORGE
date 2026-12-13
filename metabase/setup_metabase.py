"""Provision Metabase from code: first admin, Postgres connection, cards, dashboard.

    python -m metabase.setup_metabase                 # provision + verify every card runs
    python -m metabase.setup_metabase --require-data  # also fail unless revenue > 0 (CI)

Idempotent: safe to re-run. Creates the admin only when no user exists
yet (POST /api/setup with the setup token from /api/session/properties),
logs in afterwards, adds the database if missing, creates missing cards,
updates cards whose SQL or display no longer matches queries.sql, places
them on the dashboard (dashcards matched by card id and reused), and
archives cards this script had placed on the dashboard that are no longer
defined. Finally every card's query is run through Metabase itself.

Defaults assume it runs against the compose stack from the host
(METABASE_URL=http://localhost:3000) while Metabase itself connects to
Postgres as host `postgres` on the compose network, as the read-only
METABASE_DB_USER role that config/postgres/ creates. Override with env
vars -- see .env.example (METABASE_ADMIN_*, METABASE_DB_*).
Card definitions are parsed from metabase/queries.sql (single source).
"""

from __future__ import annotations

import argparse
import json
import os
import re
import time
import urllib.error
import urllib.request
from pathlib import Path

from dotenv import load_dotenv

load_dotenv(Path(__file__).resolve().parents[1] / ".env")

BASE = os.getenv("METABASE_URL", "http://localhost:3000").rstrip("/")
ADMIN_EMAIL = os.getenv("METABASE_ADMIN_EMAIL", "admin@mini.local")
ADMIN_PASSWORD = os.getenv("METABASE_ADMIN_PASSWORD", "MiniPlatform2026!")
DB_NAME = "Mini Data Platform Postgres"
DASHBOARD_NAME = "Mini Data Platform"

QUERIES_PATH = Path(__file__).resolve().parent / "queries.sql"

_CARD_HEADER = re.compile(
    r"-- Card: (?P<name>.+?) \| display: (?P<display>\w+) \| row: (?P<row>\d+) "
    r"\| col: (?P<col>\d+) \| size_x: (?P<size_x>\d+) \| size_y: (?P<size_y>\d+)"
)


def load_cards(path: Path = QUERIES_PATH) -> list[dict]:
    """Parse card definitions from queries.sql -- the single source for
    card SQL, display type and dashboard layout (see that file)."""
    text = path.read_text(encoding="utf-8")
    cards = []
    for match in _CARD_HEADER.finditer(text):
        start = match.end()
        following = _CARD_HEADER.search(text, start)
        query = text[start:following.start() if following else len(text)].strip()
        cards.append(
            {
                "name": match.group("name"),
                "display": match.group("display"),
                "query": query.removesuffix(";").strip(),
                "row": int(match.group("row")),
                "col": int(match.group("col")),
                "size_x": int(match.group("size_x")),
                "size_y": int(match.group("size_y")),
            }
        )
    if not cards:
        raise ValueError(f"no card headers found in {path}")
    return cards


CARDS = load_cards()


def call(method: str, path: str, data: dict | None = None, session: str | None = None):
    headers = {"Content-Type": "application/json"}
    if session:
        headers["X-Metabase-Session"] = session
    body = json.dumps(data).encode() if data is not None else None
    request = urllib.request.Request(BASE + path, data=body, headers=headers, method=method)
    try:
        with urllib.request.urlopen(request, timeout=60) as response:
            raw = response.read()
            return response.status, json.loads(raw) if raw else {}
    except urllib.error.HTTPError as error:
        raw = error.read()
        try:
            payload = json.loads(raw) if raw else {}
        except json.JSONDecodeError:
            payload = {"raw": raw.decode(errors="replace")}
        return error.code, payload


def items(payload: object) -> list[dict]:
    """List endpoints differ per resource in this version: some return a
    bare list, databases return {"data": [...]}. Accept both."""
    if isinstance(payload, list):
        return payload
    if isinstance(payload, dict):
        data = payload.get("data")
        if isinstance(data, list):
            return data
    return []


def card_sql(card: dict) -> str | None:
    """The native SQL of a saved card, in either query shape Metabase
    returns: legacy {"native": {"query": ...}} or MBQL 5
    {"stages": [{"native": ...}]}. None when it is not a native query."""
    query = card.get("dataset_query") or {}
    native = query.get("native")
    if isinstance(native, dict) and isinstance(native.get("query"), str):
        return native["query"]
    stages = query.get("stages")
    if isinstance(stages, list) and stages and isinstance(stages[0].get("native"), str):
        return stages[0]["native"]
    return None


def card_needs_update(card: dict, spec: dict) -> bool:
    """True when a saved card no longer matches its queries.sql block."""
    sql = card_sql(card)
    return (
        card.get("display") != spec["display"]
        or sql is None
        or sql.strip() != spec["query"]
    )


def first_value(result: dict) -> object:
    """The first cell of a card query result (what a scalar card shows)."""
    rows = result.get("data", {}).get("rows") or []
    return rows[0][0] if rows and rows[0] else None


def require(status: int, payload: object, what: str) -> dict:
    """Stop on an HTTP error; otherwise the payload as a dict ({} if not one)."""
    if status >= 300:
        raise SystemExit(f"{what} failed ({status}): {payload}")
    return payload if isinstance(payload, dict) else {}


def wait_healthy() -> None:
    for _ in range(60):
        status, _ = call("GET", "/api/health")
        if status == 200:
            return
        time.sleep(5)
    raise SystemExit("metabase did not become healthy")


def login() -> str:
    _, props = call("GET", "/api/session/properties")
    if not props.get("has-user-setup"):
        status, session = call(
            "POST",
            "/api/setup",
            {
                "token": props.get("setup-token"),
                "user": {
                    "first_name": "Mini",
                    "last_name": "Admin",
                    "email": ADMIN_EMAIL,
                    "password": ADMIN_PASSWORD,
                },
                "prefs": {"site_name": "Mini Data Platform"},
            },
        )
        session_id = require(status, session, "setup first admin")["id"]
        print("created first admin")
        return session_id
    status, session = call("POST", "/api/session", {"username": ADMIN_EMAIL, "password": ADMIN_PASSWORD})
    return require(status, session, "login")["id"]


def ensure_database(session: str) -> int:
    _, databases = call("GET", "/api/database", session=session)
    for database in items(databases):
        if database.get("name") == DB_NAME:
            print(f"database exists: {DB_NAME} (id={database['id']})")
            return int(database["id"])
    status, database = call(
        "POST",
        "/api/database",
        {
            "name": DB_NAME,
            "engine": "postgres",
            "details": {
                "host": os.getenv("METABASE_DB_HOST", "postgres"),
                "port": int(os.getenv("METABASE_DB_PORT", "5432")),
                "dbname": os.getenv("POSTGRES_DB", "airflow"),
                # Read-only role limited to the analytics schema
                # (config/postgres/init-metabase.sh).
                "user": os.getenv("METABASE_DB_USER", "metabase_ro"),
                "password": os.getenv("METABASE_DB_PASSWORD", "metabase-ro-change-me"),
                "ssl-mode": "disable",
            },
        },
        session,
    )
    created = require(status, database, "create database")
    print(f"database created: {DB_NAME} (id={created['id']})")
    return int(created["id"])


def card_payload(database_id: int, spec: dict) -> dict:
    return {
        "name": spec["name"],
        "type": "question",
        "display": spec["display"],
        "visualization_settings": {},
        "dataset_query": {
            "database": database_id,
            "type": "native",
            "native": {"query": spec["query"]},
        },
    }


def ensure_cards(session: str, database_id: int) -> list[tuple[dict, int]]:
    """Create missing cards and update drifted ones. One card listing."""
    _, cards = call("GET", "/api/card", session=session)
    by_name = {card.get("name"): card for card in items(cards)}
    placed: list[tuple[dict, int]] = []
    for spec in CARDS:
        existing = by_name.get(spec["name"])
        if existing is None:
            status, card = call("POST", "/api/card", card_payload(database_id, spec), session)
            card_id = int(require(status, card, f"create card {spec['name']}")["id"])
            print(f"card created: {spec['name']} (id={card_id})")
        else:
            card_id = int(existing["id"])
            if card_needs_update(existing, spec):
                status, card = call(
                    "PUT", f"/api/card/{card_id}", card_payload(database_id, spec), session
                )
                require(status, card, f"update card {spec['name']}")
                print(f"card updated to match queries.sql: {spec['name']} (id={card_id})")
        placed.append((spec, card_id))
    return placed


def ensure_dashboard(session: str, card_ids: list[tuple[dict, int]]) -> int:
    _, dashboards = call("GET", "/api/dashboard", session=session)
    dashboard_id = next(
        (int(d["id"]) for d in items(dashboards) if d.get("name") == DASHBOARD_NAME), None
    )
    if dashboard_id is None:
        status, dashboard = call(
            "POST",
            "/api/dashboard",
            {"name": DASHBOARD_NAME, "description": "Created by metabase/setup_metabase.py"},
            session,
        )
        dashboard_id = int(require(status, dashboard, "create dashboard")["id"])
        print(f"dashboard created: {DASHBOARD_NAME} (id={dashboard_id})")

    _, detail = call("GET", f"/api/dashboard/{dashboard_id}", session=session)
    existing = {dc.get("card_id"): dc.get("id") for dc in detail.get("dashcards", [])}
    dashcards = []
    for position, (spec, card_id) in enumerate(card_ids, start=1):
        dashcards.append(
            {
                "id": existing.get(card_id, -position),
                "card_id": card_id,
                "row": spec["row"],
                "col": spec["col"],
                "size_x": spec["size_x"],
                "size_y": spec["size_y"],
            }
        )
    # The PUT is a full replace: dashcards not sent are removed.
    status, _ = call("PUT", f"/api/dashboard/{dashboard_id}", {"dashcards": dashcards}, session)
    require(status, {}, "place dashcards")
    print(f"dashboard cards placed ({len(dashcards)} cards)")

    # Cards that were on this dashboard but are no longer in queries.sql
    # (e.g. renamed) would linger as orphan saved questions: archive them.
    current = {card_id for _, card_id in card_ids}
    for stale_id in sorted(cid for cid in existing if cid is not None and cid not in current):
        status, payload = call("PUT", f"/api/card/{stale_id}", {"archived": True}, session)
        require(status, payload, f"archive card {stale_id}")
        print(f"archived card no longer in queries.sql (id={stale_id})")
    return dashboard_id


def verify_cards(session: str, card_ids: list[tuple[dict, int]], require_data: bool) -> None:
    """Run every card's SQL through Metabase itself: guards against a
    dashboard that exists on paper but queries a broken connection or a
    missing view. With require_data, the first card (total revenue) must
    also be a positive number, proving data reached the dashboard."""
    for position, (spec, card_id) in enumerate(card_ids):
        status, result = call("POST", f"/api/card/{card_id}/query", {}, session)
        result = require(status, result, "run card query")
        if result.get("status") != "completed":
            raise SystemExit(f"card {spec['name']!r} query did not complete: {str(result)[:300]}")
        rows = result.get("data", {}).get("rows", [])
        print(f"verified card {spec['name']!r} (id={card_id}, rows={len(rows)})")
        if position == 0:
            value = first_value(result)
            # One machine-readable line; CI compares it with PostgreSQL.
            print(f"metabase_first_card_value={value}")
            if require_data and not (isinstance(value, int | float) and value > 0):
                raise SystemExit(f"{spec['name']!r} returned {value!r}; expected a positive number")


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description="provision the Metabase dashboard")
    parser.add_argument(
        "--require-data",
        action="store_true",
        help="fail unless the first card (total revenue) returns a positive number",
    )
    args = parser.parse_args(argv)

    wait_healthy()
    session = login()
    database_id = ensure_database(session)
    card_ids = ensure_cards(session, database_id)
    dashboard_id = ensure_dashboard(session, card_ids)
    verify_cards(session, card_ids, args.require_data)
    print(f"done: {BASE}/dashboard/{dashboard_id}")


if __name__ == "__main__":
    main()
