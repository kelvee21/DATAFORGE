# Mini Data Platform (Dockerized)

An end-to-end data platform in Docker Compose: a seeded sales data
generator uploads CSV files to **MinIO**, an **Airflow** DAG detects,
cleans and loads them into **PostgreSQL**, and **Metabase** reports KPIs
and trends from the loaded data. One `docker-compose.yml` runs the whole
platform; GitHub Actions lints, tests, builds, deploys it to a test
environment and validates the data flow end to end.

## The story in one picture

```text
generate_sales.py ──PUT sales_seed42_<UTC µs timestamp>_<8 hex>.csv──► MinIO bucket raw/
                                                              │
Airflow DAG "mini_data_platform" (every 10 min + manual)      │
  ensure_analytics_schema → detect_new_files → clean_and_load → archive_files
                                                              │
        analytics.fact_sales + etl_run_log ◄──────────────────┘
                              │   (read-only role, analytics schema only)
                    Metabase dashboard (6 cards, each over a KPI view)
```

## Requirements map

Where each part of the lab brief is implemented, and how to check it.

| Lab requirement | Implemented in | Verified by |
| --- | --- | --- |
| Four services in one `docker-compose.yml` | `docker-compose.yml` (`postgres`, `minio`, `airflow-*`, `metabase`) | `docker compose config -q` in CI `build` |
| Persistent storage with volumes | named volumes `postgres_data` (also holds Metabase's own data), `minio_data` | data survives `docker compose down` / `up` |
| Network bridge: Airflow ↔ MinIO / PostgreSQL | explicit bridge network `platform`; services reach each other by name | the DAG reads `minio:9000` and `postgres:5432` |
| Synthetic data generator | `data_generator/generate_sales.py` | `tests/test_data_generator.py` |
| DAG detects new files in MinIO | `detect_new_files` (raw/ listing minus `etl_run_log`) | CI "Scheduler detects a newly uploaded object" |
| Cleaning and transformation | `include/transform.py` | `tests/test_transform.py` |
| Load into PostgreSQL | `clean_and_load`, `include/sql/create_analytics_postgres.sql` | CI row-count assertions + integration suite |
| Failure alerts (Gmail, optional) | `SmtpNotifier` `on_failure_callback` in `dags/mini_data_platform.py`; `AIRFLOW_CONN_SMTP_GMAIL` in compose | `tests/test_dag.py` alert tests (attached when `ALERT_EMAIL` set, absent otherwise) |
| Metabase connected to PostgreSQL | `metabase/setup_metabase.py` (read-only role) | CI provisioning step |
| Dashboard with KPIs and trends | `metabase/queries.sql` (6 cards) | every card's query is run through the Metabase API in CI |
| CI: build and lint images | `lint` (ruff, hadolint, shellcheck) + `build` jobs | every push and PR |
| CD: deploy to a test environment | `deploy-and-validate` job, GitHub environment `test` | pushes to `main` and `v*` tags |
| Data flow validation MinIO → Airflow → PostgreSQL → Metabase | `deploy-and-validate` job | Metabase's total revenue must equal PostgreSQL's |

## Architecture

| Container | Role | Lab part |
| --- | --- | --- |
| `postgres` (PostgreSQL 16) | database `airflow`: Airflow metadata (`public` schema) + the warehouse (`analytics` schema); database `metabase`: Metabase's own data | Storage |
| `minio` | S3-compatible object storage: `raw/` landing zone, `processed/` archive | Collection |
| `minio-init` | one-shot: creates the `raw` and `processed` buckets | Collection |
| `airflow-*` | Orchestration: detects files, cleans with pandas, loads PostgreSQL | Processing |
| `metabase` | BI dashboard over the `analytics` KPI views | Visualization |

All services sit on one explicit bridge network (`platform`); containers
reach each other by service name (`postgres`, `minio`). Data persists in
named volumes. Metabase uses two PostgreSQL roles, both created by
`config/postgres/init-metabase.sh`:

- `metabase_ro` runs the dashboard's queries. It can only read the
  `analytics` schema: it cannot write, and it cannot see Airflow's
  metadata tables in the same database.
- `metabase_app` owns the `metabase` database on the same server, where
  Metabase keeps its own users, cards and dashboards (instead of the
  default embedded H2 file, which Metabase does not support for
  production). It is a separate database rather than a schema because
  Metabase's migrations always create their tables in schema `public`,
  and `public` of the `airflow` database belongs to Airflow.

## Run it

```bash
cp .env.example .env        # set the passwords; override host ports if taken
mkdir -p logs config
docker compose up -d --build
```

On Linux, set `AIRFLOW_UID` in `.env` to your own uid (`id -u`) so the
containers can write the bind-mounted `logs/` and `config/` folders.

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
docker compose exec -e METABASE_URL=http://metabase:3000 airflow-scheduler python -m metabase.setup_metabase
```

For seed 42 with `--rows 500 --bad-rate 0.02` the generator makes 9 of 500
rows invalid, so the run above loads 491 and rejects 9 (a file fails only
when more than 5% of its rows are rejected).

**Upgrading an existing stack.** The Metabase roles and database are
created when the `postgres` volume is first initialised. On an older
volume, create them once by hand, then recreate Metabase and provision it
again (the earlier H2 file is no longer used, and the old `metabase_data`
volume can be removed):

```bash
docker compose exec postgres bash /docker-entrypoint-initdb.d/init-metabase.sh
docker compose up -d metabase
docker compose exec -e METABASE_URL=http://metabase:3000 airflow-scheduler python -m metabase.setup_metabase
```

Or start from fresh volumes (`docker compose down -v`).

## How the pipeline handles failure

| Situation | What happens |
| --- | --- |
| Bad rows in a file | Rejected with a reason (e.g. `quantity: must be > 0`) and counted in `etl_run_log`; the good rows load. The rules mirror every constraint of `fact_sales` (UUID key, lengths, CHECKs), so a row that passes cleaning cannot make PostgreSQL refuse the file. |
| More than 5% of a file rejected, a missing column, or a database error | That file fails and stays in `raw/` for inspection. Every other file in the run still loads. The task then fails, naming each bad file, so the run shows red. |
| Task retry | Files already committed are skipped; only the failed files are tried again. |
| A run fails after some files committed | Those files are archived to `processed/` by the next successful run (archiving reads `etl_run_log`, not just the current run's list). |
| The same file processed twice | No duplicates: `etl_run_log.source_file` is unique and `fact_sales.order_id` is the primary key (`ON CONFLICT DO NOTHING`). |
| A key re-uploaded after it was loaded | Not reloaded. Identical bytes are archived again; different bytes stay in `raw/` with a warning, so the archived original is never overwritten (compared by MinIO ETag). Upload new data under a new key. |

## Tests

```bash
pip install -r requirements-dev.txt --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-3.4.0/constraints-3.13.txt"
ruff check dags include data_generator scripts tests metabase
python -m pytest tests -q   # suites that need Linux, boto3 or a live stack skip themselves
```

The DAG-structure tests (`tests/test_dag.py`) need Airflow on Linux (they
use `fcntl`); CI's `test` job runs them on Ubuntu. Locally, run them in
the container. pytest is a dev dependency, so install it there first:

```bash
docker compose exec airflow-scheduler python -m pip install -q --target /tmp/pytest-deps pytest==8.4.2
docker compose exec airflow-scheduler bash -c "cd /opt/airflow && PYTHONPATH=/tmp/pytest-deps python -m pytest tests/test_dag.py -q"
```

The end-to-end suite runs against the real MinIO and PostgreSQL, gated by
`RUN_INTEGRATION=1`. Pause the DAG first so the 10-minute schedule cannot
race it. It asserts exact seeded counts, so it expects fresh volumes, as
in CI:

```bash
docker compose exec airflow-scheduler airflow dags pause mini_data_platform
docker compose exec airflow-scheduler bash -c "cd /opt/airflow && RUN_INTEGRATION=1 PYTHONPATH=/tmp/pytest-deps python -m pytest tests/test_pipeline_integration.py -q"
docker compose exec airflow-scheduler airflow dags unpause mini_data_platform
```

## CI/CD (`.github/workflows/main.yml`)

| Job | When | What it does |
| --- | --- | --- |
| `lint` | every push and PR | ruff (Python), hadolint (`Dockerfile`), shellcheck (`config/postgres/*.sh`) |
| `test` | every push and PR | unit tests + DAG-structure tests; JUnit results uploaded as an artifact |
| `build` | every push and PR | validates the compose file, pulls the three upstream images, builds the Airflow image |
| `secrets` | every push and PR | gitleaks over the full history |
| `deploy-and-validate` | push to `main`, `v*` tags; only after the four jobs above pass | brings the stack up in the GitHub environment `test`, generates data, triggers the DAG, asserts the PostgreSQL counts, runs the integration suite and a scheduler-path check, provisions Metabase, and checks that Metabase's total revenue equals PostgreSQL's; always tears down |

Only the Airflow image is built from this repo; PostgreSQL, MinIO and
Metabase are upstream images, so "build each service image" is covered
by pulling and validating them. The lab names no deployment host, so the
GitHub-hosted runner is the test environment.

Deploy needs these repository (or `test` environment) secrets:
`POSTGRES_PASSWORD`, `MINIO_ROOT_PASSWORD`, `AIRFLOW_SECRET_KEY`,
`_AIRFLOW_WWW_USER_PASSWORD`, `METABASE_ADMIN_PASSWORD`; optionally
`METABASE_DB_PASSWORD` and `METABASE_APP_DB_PASSWORD`. Keep `POSTGRES_PASSWORD` URL-safe (letters,
digits, `-`, `_`): compose puts it inside `postgresql://` URLs.

## Design decisions

- **MinIO image.** MinIO's community images were removed from Docker Hub
  in Sep 2026 and `quay.io/minio` refuses anonymous pulls, so compose uses
  Chainguard's build of the MinIO server, pinned by digest (Chainguard
  only publishes a moving `latest`).
- **Detection is scheduled polling, not a sensor.** The DAG runs every 10
  minutes and subtracts `etl_run_log` from the `raw/` listing. An
  `S3KeySensor` would block until a file appears, return only a yes/no
  instead of the list of new keys, and add the Amazon provider; up to 10
  minutes of latency is fine for batch CSV files.
- **boto3, not `S3Hook`.** One small dependency shared by the generator,
  the bucket init and the DAG, and testable without Airflow.
- **One PostgreSQL server for everything.** In database `airflow`:
  Airflow metadata in `public`, the warehouse in `analytics`. Metabase's
  own data in a separate `metabase` database. Metabase's read-only role
  keeps the BI tool out of the Airflow metadata.
- **A flat fact table plus views.** The source is one flat CSV, so a star
  schema would add joins without benefit. Every dashboard card reads a
  view, so each KPI has one definition, reviewed in git.
- **pandas, not Spark.** Files of thousands of rows do not need a
  cluster, and the cleaning stays a pure function with unit tests.
- **Metabase provisioned by API.** `setup_metabase.py` makes the dashboard
  reproducible on any fresh volume and updates cards whose SQL drifted
  from `metabase/queries.sql`.

## Layout

```text
dags/                Airflow DAG (detect → clean/load → archive)
include/             config.py, transform.py (pure pandas), sql/ DDL + KPI views
data_generator/      seeded sales generator -> MinIO raw/
scripts/             init_minio.py (bucket bootstrap)
metabase/            setup_metabase.py + queries.sql (dashboard provisioning)
config/              postgres/init-metabase.sh (Metabase roles + database); Airflow passwords.json (generated)
tests/               unit + DAG-structure + gated integration tests
.github/workflows/   main.yml: lint, test, build, secrets, deploy + validate
docker-compose.yml   postgres + minio + airflow + metabase
```
