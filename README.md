# Mini Data Platform (Dockerized)

An end-to-end data platform in Docker Compose: a seeded sales data
generator uploads CSV files to **MinIO**, an **Airflow** DAG detects,
cleans and loads them into **PostgreSQL**, and **Metabase** reports KPIs
from the loaded data. One `docker-compose.yml` runs the whole platform.

> **Reviewer's shortcut:** the [roadmap](#the-roadmap) below maps each lab
> part to the files that implement it and how to verify it. The *why*
> behind every choice (and what the alternatives would have cost) is in
> the local-only `study/content/00-decision-log.md`; concept notes for
> defending the lab are in local-only `study/content/` (not tracked).

## The story in one picture

```text
generate_sales.py ──PUT sales_seed42_<timestamp>.csv──► MinIO bucket raw/
                                                              │
Airflow DAG "mini_data_platform" (every 10 min + manual)      │
  ensure_analytics_schema → detect_new_files → clean_and_load → archive_files
                                                              │
        analytics.fact_sales + etl_run_log ◄──────────────────┘
                              │
                    Metabase dashboard (5 cards over KPI views)
```

## Architecture

| Container | Role | Lab part |
| --- | --- | --- |
| `postgres` (PostgreSQL 16) | Airflow metadata DB + `analytics` schema (one container, two jobs) | Storage |
| `minio` | S3-compatible object storage: `raw/` landing zone, `processed/` archive | Collection |
| `airflow-*` | Orchestration: detects files, cleans with pandas, loads Postgres | Processing |
| `metabase` | BI dashboard over the `analytics` KPI views | Visualization |

All services sit on one explicit bridge network (`platform`); containers
reach each other by service name (`postgres`, `minio`). Data persists in
named volumes (`postgres_data`, `minio_data`, `metabase_data`).

One image note worth knowing before you `pull`: MinIO's community images
were removed from Docker Hub in Sep 2026 and `quay.io/minio` now refuses
anonymous pulls (verified locally — see the local-only
`study/content/04-minio-and-s3.md`).
The compose file therefore uses Chainguard's build of the actual MinIO
server, pinned by digest.

## The roadmap

### Part 1 — Infrastructure (`docker-compose.yml`)

| Open | What it shows |
| --- | --- |
| `docker-compose.yml` | All four services, volumes, healthchecks, the `platform` network |
| `scripts/init_minio.py` | One-shot bucket creation (`raw`, `processed`) in the Airflow image |
| `Dockerfile`, `requirements.txt` | The only custom image: Airflow 3.4 + pandas + boto3 |
| `.env.example` | Every setting, grouped; copy to `.env` and change passwords |

### Part 2 — Pipeline (`dags/`, `include/`, `data_generator/`)

| Open | What it shows |
| --- | --- |
| `data_generator/generate_sales.py` | Seeded synthetic sales (deterministic), ~2% intentionally bad rows, uploads to MinIO |
| `dags/mini_data_platform.py` | Detect → clean/load → archive; idempotent per file; detection is scheduled polling, not an `S3Sensor` (the schedule is the sensor — see local-only `study/content/03-airflow-concepts.md`) |
| `include/transform.py` | The cleaning rules as pure pandas, one function per rule |
| `include/sql/create_analytics_postgres.sql` | `fact_sales`, `etl_run_log`, four KPI views |

### Part 3 — Dashboard (`metabase/`, `metabase/setup_metabase.py`)

| Open | What it shows |
| --- | --- |
| `metabase/setup_metabase.py` | Provisions admin + Postgres connection + 5 cards + dashboard via the Metabase API (idempotent) |
| `metabase/queries.sql` | The SQL behind every card (also embedded in the setup script) |

Cards: **Total revenue**, **Average order value**, **Revenue trend**
(line), **Revenue by category** (bar), **Top products** (table).

### CI/CD — `.github/workflows/main.yml`

Lint, test and secrets jobs in parallel → pull/validate/build every
service image → deploy (gated by `needs:` on lint+test+build+secrets;
also on `v*` tags) the full stack on the runner, generate data,
trigger the DAG, assert PostgreSQL counts, run the data-plane
integration suite and a scheduler-detect check in the scheduler
container, provision Metabase and verify a card query, tear down. The runner is
the test environment — the lab names no host (see the local-only
`study/content/09-cicd-github-actions.md`).

## Run it

```bash
cp .env.example .env        # set the passwords; override host ports if taken
mkdir -p logs config
docker compose up -d --build
```

Defaults from `.env.example` (override in `.env` if another stack uses them):
Airflow UI <http://localhost:8080> (`admin`/`admin`), MinIO console
<http://localhost:9001>, Metabase <http://localhost:3000>, PostgreSQL
`localhost:5435`.

Then:

```bash
# 1. Generate 500 seeded sales rows into MinIO raw/
docker compose exec airflow-scheduler python -m data_generator.generate_sales --rows 500 --seed 42

# 2. Trigger the DAG (it also runs on its own every 10 minutes)
docker compose exec airflow-scheduler airflow dags trigger mini_data_platform

# 3. Check the load (expect loaded = 491, rejected = 9 for the default seed)
docker compose exec postgres psql -U airflow -d airflow \
  -c "SELECT source_file, input_rows, loaded_rows, rejected_rows FROM analytics.etl_run_log;"

# 4. Provision Metabase (admin, database connection, cards, dashboard)
python -m metabase.setup_metabase   # host python; or via the UI steps in study/08
```

For seed 42 with `--rows 500 --bad-rate 0.02` the generator marks 9 of 500
rows invalid, so the run above loads 491 and rejects 9 (the reject gate
fails the task only above 5%).

## Tests

```bash
pip install -r requirements-dev.txt
ruff check dags include data_generator scripts tests
python -m pytest tests/test_transform.py tests/test_data_generator.py tests/test_setup_metabase.py tests/test_init_minio.py -q
```

(`test_init_minio.py` skips itself when boto3 is not installed; the
pinned dev requirements include it.) The DAG-structure tests need
Airflow on Linux (they use `fcntl`), so run them in the container —
CI's test job runs them on its Ubuntu runner:
`docker compose exec airflow-scheduler python -m pytest tests/test_dag.py -q`
(pytest is a dev dependency — `pip install pytest==8.4.2` in the container
first). The end-to-end test is gated the same way as in the Flight lab:

```bash
docker compose exec --user airflow airflow-scheduler python -m pip install pytest==8.4.2
docker compose exec airflow-scheduler airflow dags pause mini_data_platform
docker compose exec airflow-scheduler bash -c "cd /opt/airflow && RUN_INTEGRATION=1 python -m pytest tests/test_pipeline_integration.py -q"
docker compose exec airflow-scheduler airflow dags unpause mini_data_platform
```

## Docs & study notes

`python study/build.py` renders the lab spec, this README and the study
chapters into one self-contained `study/index.html` you can open in a
browser or VS Code.

Local-only `study/content/` holds the defense material: the decision
log (every choice, its alternatives, and what choosing differently
would have changed in this lab), per-technology chapters, a
technology-differences reference, and a code-review Q&A. Start with
`00-decision-log.md`. (The `study/` folder is gitignored — it stays
on the local machine, like `plan/`.)

## Layout

```text
dags/                Airflow DAG (detect → clean/load → archive)
include/             config.py, transform.py (pure pandas), sql/ DDL + KPI views
data_generator/      seeded sales generator -> MinIO raw/
scripts/             init_minio.py (bucket bootstrap)
metabase/            setup_metabase.py + queries.sql (dashboard provisioning)
config/              Airflow passwords.json mount point (generated)
tests/               unit + DAG-structure + gated integration tests
study/content/       study chapters incl. the decision log (local only)
.github/workflows/   main.yml: lint/test, build, deploy+validate
docker-compose.yml   postgres + minio + airflow + metabase
```
