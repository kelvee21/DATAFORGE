"""Provision Metabase from code: first admin, Postgres connection, cards, dashboard.

    python -m metabase.setup_metabase

Idempotent: safe to re-run. Creates the admin only when no user exists
yet (POST /api/setup with the setup token from /api/session/properties),
logs in afterwards, adds the database if missing, and creates any
missing cards/dashboard (dashcards are matched by card id and reused).

Defaults assume it runs against the compose stack from the host
(METABASE_URL=http://localhost:3000) while Metabase itself connects to
Postgres as host `postgres` on the compose network. Override with env
vars -- see .env.example (METABASE_ADMIN_*, METABASE_DB_HOST/PORT).
Card definitions are parsed from metabase/queries.sql (single source).
"""

from __future__ import annotations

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


def require(status: int, payload: object, what: str) -> dict:
    if status >= 300:
        raise SystemExit(f"{what} failed ({status}): {payload}")
    assert isinstance(payload, dict)
    return payload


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
        print("created first admin")
        return require(status, session, "setup first admin")["id"]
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
                "user": os.getenv("POSTGRES_USER", "airflow"),
                "password": os.getenv("POSTGRES_PASSWORD", "change-me"),
                "ssl-mode": "disable",
            },
        },
        session,
    )
    created = require(status, database, "create database")
    print(f"database created: {DB_NAME} (id={created['id']})")
    return int(created["id"])


def ensure_card(session: str, database_id: int, spec: dict) -> int:
    _, cards = call("GET", "/api/card", session=session)
    card_list = items(cards)
    for card in card_list:
        if card.get("name") == spec["name"]:
            return int(card["id"])
    status, card = call(
        "POST",
        "/api/card",
        {
            "name": spec["name"],
            "type": "question",
            "display": spec["display"],
            "visualization_settings": {},
            "dataset_query": {
                "database": database_id,
                "type": "native",
                "native": {"query": spec["query"]},
            },
        },
        session,
    )
    created = require(status, card, f"create card {spec['name']}")
    print(f"card created: {spec['name']} (id={created['id']})")
    return int(created["id"])


def ensure_dashboard(session: str, card_ids: list[tuple[dict, int]]) -> int:
    _, dashboards = call("GET", "/api/dashboard", session=session)
    dashboard_list = items(dashboards)
    dashboard_id = next(
        (int(d["id"]) for d in dashboard_list if d.get("name") == DASHBOARD_NAME), None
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
    status, _ = call("PUT", f"/api/dashboard/{dashboard_id}", {"dashcards": dashcards}, session)
    require(status, {}, "place dashcards")
    print(f"dashboard cards placed ({len(dashcards)} cards)")
    return dashboard_id


def verify_card_query(session: str, card_id: int) -> None:
    """Run the first card's SQL through Metabase itself. Guards against a
    dashboard that exists on paper but queries a broken connection."""
    status, result = call("POST", f"/api/card/{card_id}/query", {}, session)
    require(status, result if isinstance(result, dict) else {}, "run card query")
    if result.get("status") != "completed":
        raise SystemExit(f"card {card_id} query did not complete: {str(result)[:300]}")
    rows = result.get("data", {}).get("rows", [])
    print(f"verified card {card_id} query (status=completed, rows={len(rows)})")


def main() -> None:
    wait_healthy()
    session = login()
    database_id = ensure_database(session)
    card_ids = [(spec, ensure_card(session, database_id, spec)) for spec in CARDS]
    dashboard_id = ensure_dashboard(session, card_ids)
    verify_card_query(session, card_ids[0][1])
    print(f"done: {BASE}/dashboard/{dashboard_id}")


if __name__ == "__main__":
    main()
