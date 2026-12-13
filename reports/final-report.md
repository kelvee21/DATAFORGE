# Mini Data Platform (Dockerized) — Final Report

**Name:** Fabrice Sheja
**Date:** 14 December 2026
**Version:** 1.1.1
**Repository:** `github.com/kelvee21/DATAFORGE`

---

## Contents

1. [Summary](#1-summary)
2. [Brief coverage](#2-brief-coverage)
3. [Architecture overview](#3-architecture-overview)
4. [Data plane](#4-data-plane)
5. [Delivery plane](#5-delivery-plane)
6. [Testing strategy](#6-testing-strategy)
7. [Operations runbook](#7-operations-runbook)
8. [Design decisions](#8-design-decisions)
9. [Problems found and fixed](#9-problems-found-and-fixed)
10. [Limitations and next steps](#10-limitations-and-next-steps)
11. [Conclusion](#11-conclusion)
- [Appendix A — Repository layout](#appendix-a--repository-layout)
- [Appendix B — Configuration reference](#appendix-b--configuration-reference)
- [Appendix C — Reproducing the validation](#appendix-c--reproducing-the-validation)

---

## 1. Summary

I built a complete batch data platform in a single Docker Compose stack. A seeded
Python generator writes synthetic sales CSVs to **MinIO**, an **Airflow** DAG
detects new files every ten minutes, cleans them with pandas, rejects bad rows,
loads the good rows into **PostgreSQL** in one transaction per file, and archives
the processed files. **Metabase** serves a six-card KPI dashboard from SQL views
over the warehouse. GitHub Actions lints, tests, builds, deploys and then proves
the whole flow on a fresh test environment.

The platform is deliberately split into two planes, and this report describes
each one separately:

- The **data plane** is what happens at runtime: bytes move from the generator
  to MinIO, rows move through Airflow into PostgreSQL, and numbers are served by
  Metabase. It exists while the stack is running.
- The **delivery plane** is how the data plane gets built, checked and shipped:
  Git history, continuous integration, image build, secret injection, the test
  environment, end-to-end validation and teardown.

**Results at a glance**

| Item | Result |
| --- | --- |
| Compose services | 9 defined, 7 long-running (plus two one-shot init jobs) |
| Airflow DAG | `mini_data_platform`, 4 tasks, every 10 minutes, `max_active_runs=1` |
| Data quality gate | A file fails when more than 5% of its rows are rejected |
| Seed 44 example | 500 rows in, 496 loaded, 4 rejected, 0 duplicated on re-run |
| Dashboard | 6 cards over 5 KPI views, read-only database role |
| CI/CD | 5 jobs: `lint`, `test`, `build`, `secrets`, `deploy-and-validate` |
| Tests | 40 collected: 35 pass in CI, 5 integration tests run in the deploy job |
| Security | gitleaks over full history, GitHub Secrets injected at deploy, push protection |
| Release | tag `v1.1.1`, both `main` and tag pipelines green |

---

## 2. Brief coverage

The brief sets out the platform capabilities and the delivery behaviour expected
of them. The table maps each requirement to the implementation that satisfies it
and to the evidence a reviewer can check.

| Lab requirement | Implementation | Evidence |
| --- | --- | --- |
| Four services in one `docker-compose.yml` | `postgres`, `minio`, `airflow-*`, `metabase` | `docker compose config -q` in CI |
| Persistent storage with Docker volumes | named volumes `postgres_data`, `minio_data` | data survives `down` / `up` |
| Bridge network between services | explicit `platform` bridge; service-name DNS | DAG reaches `minio:9000` and `postgres:5432` |
| Synthetic data generator | `data_generator/generate_sales.py` | 7 unit tests |
| DAG detects new files in MinIO | `detect_new_files` subtracts `etl_run_log` from `raw/` | CI "scheduler detects" step |
| Cleaning and transformation | `include/transform.py` (pure pandas) | 11 unit tests |
| Load into PostgreSQL | `clean_and_load`, `include/sql/create_analytics_postgres.sql` | exact row-count assertions |
| Metabase connected to PostgreSQL | `metabase/setup_metabase.py`, read-only role | CI provisions every card |
| KPI dashboard | `metabase/queries.sql`, 6 cards | Metabase value equals PostgreSQL value |
| CI: build and lint each image | Airflow image built; upstream images pulled and validated | `lint` + `build` jobs |
| CD: deploy to a test environment | `deploy-and-validate`, GitHub environment `test` | `main` and `v*` tag runs |
| Data flow validation | MinIO → Airflow → PostgreSQL → Metabase | deploy job assertions |

---

## 3. Architecture overview

The two planes meet at exactly one artifact: the checked-out commit. Everything
to its left (review, CI, secrets, environment) is delivery. Everything to its
right (containers, buckets, schemas, dashboard) is data. This separation is what
makes the deployment repeatable: the same commit produces the same platform on a
laptop or on a fresh runner.

| | Data plane | Delivery plane |
| --- | --- | --- |
| Question it answers | Where does data go, and what happens to bad data? | How does code reach a verified environment? |
| Main actors | Generator, MinIO, Airflow, PostgreSQL, Metabase | Git, GitHub Actions, Docker, GitHub Secrets |
| State | Buckets, tables, run log, dashboard | Commit graph, job results, environment history |
| Failure mode | File left in `raw/`, task retried, alert sent | Red check, no deployment |
| Evidence | `etl_run_log`, Airflow UI, Metabase | GitHub Actions runs, integration suite |

![System context](diagrams/system-context.png)

*Figure 1 — System context: the delivery chain on top and the platform as one
deployable unit.*

---

## 4. Data plane

### 4.1 Runtime topology

![Data plane architecture](diagrams/data-plane.png)

*Figure 2 — Data plane: containers, storage, database schemas and the numbered
path of one file.*

All services share one explicit bridge network (`platform`) and reach each other
by service name. Only the UIs are published to the host.

| Service | Image | Role | State |
| --- | --- | --- | --- |
| `postgres` | `postgres:16` | Airflow metadata (`public`), warehouse (`analytics`), Metabase app database | `postgres_data` |
| `minio` | Chainguard MinIO, pinned digest | S3-compatible object storage | `minio_data` |
| `minio-init` | Airflow image (boto3) | one-shot: creates `raw/` and `processed/` | — |
| `airflow-init` | Airflow image | one-shot: DB migration, writes login password file | `postgres_data` |
| `airflow-apiserver` | `mini-data-platform-airflow:3.4.0` | Airflow UI and execution API | bind-mounted `dags/`, `include/`, `logs/` |
| `airflow-scheduler` | same | schedules DAG runs and executes tasks (`LocalExecutor`) | same |
| `airflow-dag-processor` | same | parses DAG files | same |
| `airflow-triggerer` | same | deferred work (not used heavily here) | same |
| `metabase` | `metabase/metabase:v0.65.9` | dashboard and KPI cards | `postgres_data` (database `metabase`) |

### 4.2 The journey of one file

1. **Generate.** `python -m data_generator.generate_sales --rows 500 --seed 44`
   creates a deterministic CSV and uploads it with a unique key:
   `sales_seed44_<UTC timestamp to the microsecond>_<8 hex>.csv` in `raw/`.
   The same seed always produces the same rows; `--bad-rate` decides how many
   rows are invalid.
2. **Trigger.** The scheduler runs the DAG every ten minutes (`*/10 * * * *`)
   or an operator triggers it manually. `max_active_runs=1` means two runs can
   never load at the same time.
3. **Ensure schema.** `ensure_analytics_schema` runs the DDL file, creating the
   `analytics` schema, tables, indexes and KPI views if they do not exist.
4. **Detect.** `detect_new_files` lists every CSV in `raw/` and subtracts the
   keys already recorded in `analytics.etl_run_log`. The result is a sorted list
   of genuinely new files, passed to the next task through XCom.
5. **Clean and load.** For each file, `clean_and_load` downloads the object,
   validates the required columns, casts types, applies every data-quality rule
   and splits rows into valid and rejected. If the reject ratio is above 5% the
   file is failed. Otherwise, in one transaction, the valid rows are inserted
   into `fact_sales` and one audit row is written to `etl_run_log`. Every file
   is attempted even if another one fails; the task raises at the end listing
   each failed file. A retry skips files already committed by the earlier
   attempt.
6. **Archive.** `archive_files` copies every committed file from `raw/` to
   `processed/` and deletes the raw copy. It is driven by `etl_run_log`, not by
   this run's file list, so files committed by an earlier failed run are swept
   up by the next successful run. If a key was re-uploaded with different
   content (different ETag), it is left in `raw/` with a warning; the archived
   original is never overwritten.
7. **Serve.** Metabase queries the KPI views through the read-only role
   `metabase_ro`. Its own users, cards and dashboards live in a separate
   database (`metabase`), so they never mix with Airflow's metadata.

### 4.3 DAG design and failure semantics

![DAG flow](diagrams/data-plane-dag.png)

*Figure 3 — The DAG state machine, including the reject gate and the retry path.*

| Task | Reads | Writes | On failure |
| --- | --- | --- | --- |
| `ensure_analytics_schema` | DDL file | schema, tables, views | task fails; nothing to load yet |
| `detect_new_files` | MinIO `raw/`, `etl_run_log` | XCom list of keys | task fails; run red |
| `clean_and_load` | MinIO objects, `etl_run_log` | `fact_sales`, `etl_run_log` | per-file rollback; other files still load; task raises at end |
| `archive_files` | `etl_run_log`, MinIO | MinIO `processed/`, `raw/` | committed files stay in `raw/`; next run archives them |

Task defaults are two retries with exponential backoff (2 minutes, then 4,
capped at 10). When the last retry fails, the optional `on_failure_callback`
sends a Gmail message with the task, run id, error and a link to the task log.
The callback is attached only when `ALERT_EMAIL` is set, so CI and local runs
without mail credentials behave exactly as before.

### 4.4 Data model

The source is one flat CSV, so the warehouse is one fact table plus views rather
than a star schema. A star schema would add joins without adding meaning here.

**`analytics.fact_sales`** — one row per valid source sale.

| Column | Type | Constraint |
| --- | --- | --- |
| `order_id` | UUID | primary key (natural key from the CSV) |
| `order_date` | DATE | not null |
| `customer_id` | VARCHAR(20) | not null |
| `product` | VARCHAR(100) | not null |
| `category` | VARCHAR(50) | not null |
| `quantity` | INTEGER | `CHECK (quantity > 0)` |
| `unit_price` | NUMERIC(10,2) | `CHECK (unit_price >= 0)` |
| `revenue` | NUMERIC(12,2) | `CHECK (revenue >= 0)` |
| `source_file` | VARCHAR(255) | not null, indexed |
| `loaded_at` | TIMESTAMPTZ | default `now()` |

**`analytics.etl_run_log`** — one row per loaded file, unique on `source_file`.
It stores `source_etag`, `input_rows`, `loaded_rows`, `rejected_rows` and
`loaded_at`. It is both the audit trail and the idempotency ledger: detection
skips any key already present, and archiving only moves keys present here.

The cleaning rules intentionally mirror every table constraint (UUID format,
string lengths, positive quantity, non-negative price, computed revenue), so a
row that passes cleaning cannot make PostgreSQL reject the whole file.

### 4.5 KPI layer and dashboard

Every dashboard card reads a view, so each KPI has exactly one definition,
reviewed in Git:

| View | Grain | Used by |
| --- | --- | --- |
| `vw_avg_order_value` | all rows | Total revenue, Orders, Average order value (scalar cards) |
| `vw_monthly_revenue` | month | Monthly revenue trend (line) |
| `vw_revenue_by_category` | category | Revenue by category (bar) |
| `vw_top_products` | product + category, ranked | Top products (table) |
| `vw_daily_revenue` | day | Available for ad-hoc daily analysis |

`metabase/setup_metabase.py` is idempotent. It creates the first admin only when
no user exists, adds the database connection if missing, creates missing cards,
updates cards whose SQL or display no longer matches `metabase/queries.sql`,
places them on the dashboard by card id, archives cards that were removed from
the file, and finally runs every card's query through the Metabase API. The
dashboard therefore cannot drift from the repository.

### 4.6 Data quality behavior

The generator can produce four kinds of bad row: zero quantity, negative price,
missing product and a malformed date. Cleaning additionally rejects missing
values, malformed UUIDs, out-of-range dates and duplicate order ids. Each
rejected row carries a reason (for example `quantity: not positive`), and the
counts are written to `etl_run_log` and logged with a per-reason breakdown.

The reject gate is the important operational rule:

- **At or below 5% rejected** — the good rows load, the file is archived, and
  the rejected count remains visible in the run log.
- **Above 5%** — the file's transaction rolls back completely: no facts and no
  run-log row. The file stays in `raw/`, the task fails after retries, and the
  run shows red. Other files in the same run still load.

For the default generator settings, seed 42 produces 500 rows with 9 invalid
(loaded 491, rejected 9), and seed 44 produces 500 rows with 4 invalid (loaded
496, rejected 4). These deterministic counts are what the integration tests
assert.

### 4.7 Idempotency layers

| Layer | Mechanism | What it prevents |
| --- | --- | --- |
| Detection | `raw/` keys minus `etl_run_log.source_file` | reprocessing an already committed file |
| Fact insert | `order_id` primary key + `ON CONFLICT DO NOTHING` | duplicate facts if a row is seen twice |
| Run log | `source_file` unique | two audit rows for one file |
| Transaction | one transaction per file | half-loaded files after an error |
| Archive | ETag comparison | overwriting the archived original with unloaded content |
| Retry | re-read `etl_run_log` before each file | repeating work that already committed |

### 4.8 Observability

- **Airflow UI** shows DAG structure, run history, task durations and logs.
- **`etl_run_log`** answers "which file, how many rows in/loaded/rejected, when"
  with SQL, independent of the Airflow UI.
- **Container logs** (`docker compose logs`) capture the per-reason reject
  breakdown and archive decisions.
- **Gmail alerts** (optional) notify on final task failure; they are enabled
  only when `GMAIL_USER`, `GMAIL_APP_PASSWORD` and `ALERT_EMAIL` are present in
  the local `.env`, so no mail credential is ever needed in CI.

---

## 5. Delivery plane

### 5.1 Architecture

![Delivery plane architecture](diagrams/delivery-plane.png)

*Figure 4 — Delivery plane: five GitHub Actions jobs, the deployment gate and
the eight validation steps of the deploy job.*

The workflow is `.github/workflows/main.yml`. It runs on every push to any
branch and every pull request, and additionally on `v*` tags. Because the lab
names no deployment host, the GitHub-hosted runner is the designated test
environment; the job is attached to the GitHub environment `test`, so
deployment history is recorded under the repository's Environments tab. Moving
to a real host later means replacing the bring-up steps with an SSH deploy; the
assertions stay the same.

A `concurrency` group cancels an older in-progress run for the same ref when a
newer push arrives. The workflow requests only `contents: read` by default; the
`secrets` job adds `pull-requests: write` so gitleaks can comment on a leaking
PR.

### 5.2 Jobs

| Job | When | What it does | Blocks deploy |
| --- | --- | --- | --- |
| `lint` | every push/PR | ruff on Python; hadolint on the Dockerfile; shellcheck on Postgres scripts | yes |
| `test` | every push/PR | installs dev requirements under Airflow's constraints; runs the suite; uploads JUnit XML | yes |
| `build` | every push/PR | copies `.env.example`, validates compose, pulls the three upstream images, builds the Airflow image | yes |
| `secrets` | every push/PR | gitleaks over the full history (fetch-depth 0) with default rules and no allowlist | yes |
| `deploy-and-validate` | push to `main` or `v*` tag | brings the stack up, validates data end to end, tears down | is the deployment |

`deploy-and-validate` uses `needs: [lint, test, build, secrets]`, so a red
check, a failing test, a broken image or a leaked credential all stop the
deployment. The jobs `lint`, `test`, `build` and `secrets` start in parallel.

### 5.3 The deploy job, step by step

1. **Resolve the version.** Reports the tag name, or `v$(cat VERSION)` on
   `main`; the deployed artifact is always the checked-out commit.
2. **Inject secrets.** Copies `.env.example` to `.env`, then checks that the
   five required repository/environment secrets are non-empty and fails fast
   naming any that are missing. Values are written into `.env`; GitHub masks
   them in logs. `AIRFLOW_UID` is set to the runner's uid so bind-mounted logs
   are writable.
3. **Bring the stack up.** `docker compose up -d --build`; if it fails, the
   workflow prints `airflow-init` logs. If Metabase does not become healthy
   within five minutes, its logs are printed and the job fails.
4. **Smoke the data flow.** Generates 500 rows with seed 43, triggers the DAG,
   then polls PostgreSQL until `SUM(loaded_rows) > 0`, proving the trigger path
   works.
5. **Assert the load.** Checks that `loaded_rows > 0` and that
   `SUM(loaded_rows) = COUNT(*) FROM fact_sales` — the warehouse contains
   exactly what the run log says was loaded.
6. **Run the integration suite.** Pauses the DAG so the 10-minute schedule
   cannot race the tests, runs the five integration tests against the live
   MinIO/PostgreSQL, and unpauses in an `always()` step. The suite covers exact
   seeded counts, idempotency, the reject gate, multi-file isolation and
   re-upload handling.
7. **Prove the real scheduler path.** Uploads a second file (seed 45, disjoint
   from every other step), triggers the DAG, waits for its run-log row, and
   asserts the object moved from `raw/` to `processed/`. This is deliberately
   separate from the integration suite, which runs the DAG in-process.
8. **Prove the last link.** Runs `metabase.setup_metabase --require-data`,
   parses the total revenue returned by Metabase's own API, compares it with
   PostgreSQL's `vw_avg_order_value.total_revenue`, and requires a difference
   below one cent.
9. **Tear down.** `always()`: remove `.env` and run `docker compose down -v`, so
   the runner keeps no volumes, containers or credentials.

### 5.4 Secrets and security

| Control | Implementation |
| --- | --- |
| No secrets in Git | `.env` is gitignored; `.env.example` holds placeholders only |
| Deploy credentials | GitHub Secrets: `POSTGRES_PASSWORD`, `MINIO_ROOT_PASSWORD`, `AIRFLOW_SECRET_KEY`, `_AIRFLOW_WWW_USER_PASSWORD`, `METABASE_ADMIN_PASSWORD`; optional `METABASE_DB_PASSWORD`, `METABASE_APP_DB_PASSWORD` |
| Fail-fast injection | deploy job names any missing required secret and exits before compose |
| Masking | values are passed through `env:` and `sed`; GitHub masks them in logs |
| Connection-string safety | `POSTGRES_PASSWORD` must be URL-safe (letters, digits, `-`, `_`) because compose interpolates it into `postgresql://` URLs |
| Secret scanning | gitleaks on the full history with default rules and **no allowlist**, so a finding blocks deployment |
| Push protection | enabled on the public repository, verified against the provider API |
| Least privilege | workflow defaults to `contents: read`; only the secrets job gets PR comment permission |
| Database least privilege | Metabase queries through `metabase_ro`, which is read-only and only sees the `analytics` schema; its app data lives in a separate database owned by `metabase_app` |
| Supply chain | MinIO pinned by digest; Metabase pinned to `v0.65.9`; Postgres 16; Airflow dependencies constrained to the 3.4.0 / Python 3.13 set |

Gmail credentials are intentionally **not** stored in GitHub or injected in CI.
Failure alerts are a local operational feature, and CI exercises the callback
logic with tests instead of sending mail.

### 5.5 Versioning and environments

- `VERSION` contains `1.1.1`; releases are tags `v1.0.0`, `v1.0.1`, `v1.0.2` and
  `v1.1.1`.
- Every deploy runs the exact commit that triggered it. Rolling back means
  re-running the workflow at an older tag; there is no mutable "latest" server
  state in the test environment.
- The deploy job is attached to the GitHub environment `test`, which is where
  deployment history and any future protection rules live.
- The tag run and the `main` run execute the same validation; the only
  difference is the version reported in step 1.

### 5.6 Delivery evidence

Both pipelines completed with all five jobs green:

| Ref | Run | Result |
| --- | --- | --- |
| `main` (`f444b1c`) | [49170879741](https://github.com/kelvee21/DATAFORGE/actions/runs/49170879741) | success |
| tag `v1.1.1` | [49170889629](https://github.com/kelvee21/DATAFORGE/actions/runs/49170889629) | success |

The `test` job's progress line shows 40 tests collected: 35 passed and the five
integration tests skipped (`RUN_INTEGRATION` unset). The deploy job then ran
those five against the live stack.

---

## 6. Testing strategy

### 6.1 Suite composition

| Test file | Tests | Scope | Runs on |
| --- | ---: | --- | --- |
| `tests/test_data_generator.py` | 7 | determinism, row schema, bad-row kinds, CSV/key format | every push/PR |
| `tests/test_transform.py` | 11 | column validation, casting, every reject reason, gate boundary | every push/PR |
| `tests/test_init_minio.py` | 2 | bucket bootstrap is idempotent | every push/PR |
| `tests/test_setup_metabase.py` | 8 | card parsing, layout, SQL/JSON handling | every push/PR |
| `tests/test_dag.py` | 7 | task set/order, retries, alert callback attached/absent | every push/PR (Linux) |
| `tests/test_pipeline_integration.py` | 5 | full DAG against real MinIO + PostgreSQL | deploy job (`RUN_INTEGRATION=1`) |

On Windows, `test_dag.py` skips because Airflow's DAG parsing needs `fcntl`; it
runs in the Linux CI test job and in the scheduler container.

### 6.2 Integration cases

| Case | Seed | Assertion |
| --- | --- | --- |
| Happy path + idempotency | 44 | run log `(500, 496, 4)`; second run leaves counts unchanged; file archived; views reconcile to the cent |
| Reject gate | 123 (20% bad) | task raises `rows rejected`; no facts, no run-log row; file stays in `raw/` |
| Multiple files in one run | 7, 8 | both files load and archive; per-file counts match facts |
| Bad file between good files | 21 (good), 22 (bad), 23 (good) | both good files commit around the failure; DAG fails; after removing the bad file the next run archives both leftovers |
| Re-uploaded key | 33 | identical bytes are skipped and archived; different bytes are skipped and left in `raw/` |

Seeds are partitioned per test because `loaded_rows` for a file is zero when its
`order_id`s already landed under another key; a shared seed would make exact
counts depend on test order.

### 6.3 Beyond unit tests

The deploy job adds three checks the test suite cannot cover on a fresh runner:
the real scheduler (not `DagBag.test()`) detects and archives a new object, the
Metabase API returns the same revenue as PostgreSQL, and the whole stack comes
up from the same compose file a developer uses. This is the practical definition
of "the data flow works" for this lab.

### 6.4 What is not covered

- Gmail delivery is verified locally (SMTP authentication and a live failure
  drill) but not in CI, to keep mail credentials out of GitHub.
- There is no load or soak test; the platform is sized for lab-scale files.
- Airflow's UI itself has no browser end-to-end test; the API health check and
  the provisioning script cover it.

---

## 7. Operations runbook

### 7.1 Start and stop

```bash
cp .env.example .env          # set passwords; override ports if taken
mkdir -p logs config
docker compose up -d --build  # starts the whole platform
docker compose ps             # all services should be healthy
docker compose down           # stop, keep data
docker compose down -v        # stop and delete volumes (fresh start)
```

On Linux, set `AIRFLOW_UID` in `.env` to `id -u` so containers can write the
bind-mounted `logs/` and `config/`. The defaults in this report come from
`.env.example`; the author's workstation overrides the host ports (`8099`
Airflow, `3010` Metabase, `5436` Postgres, `9100/9101` MinIO) because other lab
stacks already use the defaults.

### 7.2 Access

| Service | URL | Login |
| --- | --- | --- |
| Airflow | <http://localhost:8080> | `admin` / `_AIRFLOW_WWW_USER_PASSWORD` |
| MinIO console | <http://localhost:9001> | `MINIO_ROOT_USER` / `MINIO_ROOT_PASSWORD` |
| Metabase | <http://localhost:3000> | `METABASE_ADMIN_EMAIL` (default `admin@mini.local`) / `METABASE_ADMIN_PASSWORD` |
| PostgreSQL | `localhost:5435` | `POSTGRES_USER` / `POSTGRES_PASSWORD` |

### 7.3 Run the pipeline

```bash
# 1. Generate data into MinIO raw/
docker compose exec airflow-scheduler \
  python -m data_generator.generate_sales --rows 500 --seed 42

# 2. Trigger the DAG (it also runs every 10 minutes)
docker compose exec airflow-scheduler airflow dags trigger mini_data_platform

# 3. Inspect the audit log
docker compose exec postgres psql -U airflow -d airflow \
  -c "SELECT source_file, input_rows, loaded_rows, rejected_rows, loaded_at
      FROM analytics.etl_run_log ORDER BY loaded_at DESC LIMIT 5;"

# 4. Provision or repair the dashboard (idempotent)
docker compose exec -e METABASE_URL=http://metabase:3000 airflow-scheduler \
  python -m metabase.setup_metabase
```

For seed 42 with the default 2% bad rate, expect 491 loaded and 9 rejected. A
file with more than 5% bad rows fails and stays in `raw/`; delete it there to
let the next run go green.

### 7.4 Tests

```bash
# Fast suite on a developer machine (Linux-only DAG tests skip)
python -m pytest tests -q

# DAG structure tests inside the scheduler container
docker compose exec airflow-scheduler python -m pip install -q --target /tmp/pytest-deps pytest==8.4.2
docker compose exec airflow-scheduler bash -c \
  "cd /opt/airflow && PYTHONPATH=/tmp/pytest-deps python -m pytest tests/test_dag.py -q"

# Integration suite against the live stack (fresh warehouse, DAG paused)
docker compose exec airflow-scheduler airflow dags pause mini_data_platform
docker compose exec airflow-scheduler bash -c \
  "cd /opt/airflow && RUN_INTEGRATION=1 PYTHONPATH=/tmp/pytest-deps python -m pytest tests/test_pipeline_integration.py -q"
docker compose exec airflow-scheduler airflow dags unpause mini_data_platform
```

### 7.5 Failure alerts (optional, local only)

Put `GMAIL_USER`, a Google app password in `GMAIL_APP_PASSWORD`, and the
recipient in `ALERT_EMAIL` in the local `.env`, then recreate the Airflow
containers (`docker compose up -d`). The `smtp_gmail` connection is built from
those values. After two retries, a failed task emails the task, run id, error
and log link. Removing `ALERT_EMAIL` disables the callback.

---

## 8. Design decisions

| Decision | Why | Alternative rejected |
| --- | --- | --- |
| Scheduled polling instead of `S3KeySensor` | one list call per run; returns the actual new keys; no long-blocking tasks | sensor blocks the run when no file exists and returns only true/false |
| boto3 instead of `S3Hook` | one small dependency shared by generator, init and DAG; testable without Airflow | provider-specific hook adds weight for four S3 calls |
| Flat fact table + views | source is one flat CSV; avoids joins with no business meaning; each KPI defined once | star schema adds dimension tables that nothing needs |
| pandas instead of Spark | lab-scale files; pure functions with unit tests; small image | a cluster for a few thousand rows is operationally heavy |
| One PostgreSQL server, separate schemas/databases | fewer moving parts; Airflow metadata, warehouse and Metabase app data are isolated by schema/database and role | a second database server adds cost without isolation benefit here |
| Read-only Metabase role | BI tool cannot write and cannot see Airflow metadata | using the owner account would give Metabase write access to everything |
| Metabase provisioned by API | reproducible dashboard on any fresh volume; card SQL cannot drift from Git | clicking the dashboard by hand is not repeatable |
| Hosted runner as test environment | the lab names no host; the runner is disposable and proves a clean deploy | a permanent VM adds cost and drift for no extra signal |
| Provider constraint file in CI | tests run the exact dependency set the Airflow image uses | unpinned installs can disagree with Airflow's tested versions |
| MinIO digest pin | Chainguard only publishes a moving `latest`; digest makes builds reproducible | community MinIO images no longer exist / anonymous pulls fail |

---

## 9. Problems found and fixed

1. **An `@` in the Postgres password corrupted the connection URL.** Compose
   interpolates the password into `postgresql://` URLs, so the deploy secret now
   has a documented URL-safe charset and the secret was rotated.
2. **Airflow 3 moved and renamed several APIs.** `BaseHook` comes from
   `airflow.sdk`, the execution API URL must be shared by all containers, and
   login uses the simple auth manager's `passwords.json` rather than an
   `airflow users create` command. The stack was updated accordingly.
3. **Host-uid containers could not resolve a username.** Airflow's CLI metrics
   wrapper calls `getpass.getuser()`, which fails for an unknown uid; setting
   `USER`/`LOGNAME` in the container environment fixed it.
4. **`DagBag.get_dag()` queries the metadata DB on a fresh runner.** The
   structure tests use `bag.dags[...]` instead, so they test DAG parsing rather
   than database migration state.
5. **CI integration tests raced the 10-minute schedule.** The deploy job pauses
   the DAG before running `DagBag.test()` and unpauses in an `always()` step.
6. **Exact seeded counts depended on test order.** Two tests reusing a seed made
   `loaded_rows` resolve to zero because the `order_id`s were already loaded
   under another key. Seeds are now partitioned per test.
7. **A rejected file would fail forever.** Failed files stay in `raw/` by design
   for inspection; the runbook documents that the operator removes the bad file,
   after which the next run archives the committed leftovers.
8. **MinIO community images disappeared.** The stack pins Chainguard's MinIO
   build by digest and documents the trade-off in the README.
9. **Metabase roles only exist on a fresh volume.** The upgrade path is
   documented: run `init-metabase.sh` on an existing volume, recreate Metabase,
   then re-provision.
10. **A local credential paste went into the tracked example file.** It was
    caught before any commit: the values were moved to the gitignored `.env`,
    `.env.example` was restored, and the tracked tree was verified clean. The
    repository history has been scanned by gitleaks since.

---

## 10. Limitations and next steps

- **Single node.** `LocalExecutor` and one scheduler are enough for lab-scale
  data. A production setup would use the Kubernetes or Celery executor with
  external metadata storage.
- **Batch latency.** Files are picked up on the next ten-minute tick. Event
  notifications (S3 → queue → DAG) would cut latency if the platform needed it.
- **No real deployment host.** The GitHub runner is torn down after each
  validation. A real environment would add a protected GitHub environment, TLS,
  DNS and an SSH deploy step.
- **Alerts are local-only.** Gmail alerts are useful for an operator's laptop,
  but a production platform would centralize alerting (PagerDuty, Slack,
  Prometheus Alertmanager) and alert on missed SLAs, not only task failures.
- **No retention policy.** `processed/` grows forever and PostgreSQL keeps all
  history. MinIO lifecycle rules and table partitioning would be the next
  storage improvements.
- **No data contract layer.** Additive schema changes are handled by
  `ALTER TABLE ... IF NOT EXISTS` and `CREATE OR REPLACE VIEW`, but a schema
  registry or dbt tests would catch incompatible changes earlier.
- **Metabase app data shares the Postgres server.** It is a separate database
  and role, but a dedicated server would isolate BI load from the warehouse.

---

## 11. Conclusion

The platform meets the brief on both planes. At runtime, a file moves through
MinIO, Airflow and PostgreSQL with explicit quality gates, per-file transactions,
idempotency at five layers and a dashboard whose numbers reconcile with the
warehouse. At delivery time, every commit is linted, tested, scanned and built;
every deployment to `main` or a release tag is only allowed after those checks,
and the deployment itself proves the data flow, the scheduler path and the
Metabase API before tearing everything down.

The result is not just a working demo: the same repository produces the same
platform from a clean checkout, and the evidence for that claim is in the run
logs, the integration suite and the green GitHub Actions runs linked above.

---

## Appendix A — Repository layout

```text
DATAFORGE/
├── dags/
│   └── mini_data_platform.py        # detect → clean/load → archive, alerts
├── data_generator/
│   └── generate_sales.py            # seeded CSV generator → MinIO raw/
├── include/
│   ├── config.py                    # buckets, connections, thresholds, retries
│   ├── minio_client.py              # shared boto3 client
│   ├── transform.py                 # pandas cleaning + reject reasons
│   └── sql/
│       └── create_analytics_postgres.sql   # schema, fact, run log, views
├── metabase/
│   ├── setup_metabase.py            # idempotent API provisioning
│   └── queries.sql                  # 6 cards, single source
├── scripts/
│   └── init_minio.py                # raw/ and processed/ buckets
├── config/
│   └── postgres/init-metabase.sh    # metabase_ro + metabase_app roles
├── tests/                           # 40 tests (unit, DAG, integration)
├── reports/
│   ├── final-report.md              # this report
│   └── diagrams/                    # Mermaid sources, SVG and PNG renders
├── .github/workflows/main.yml       # 5 CI/CD jobs
├── docker-compose.yml               # 9 services, one bridge network
├── Dockerfile                       # Airflow image
├── requirements.txt                 # runtime dependencies
├── requirements-dev.txt             # test/lint dependencies
├── .env.example                     # placeholders, no secrets
└── README.md                        # quick start and design notes
```

`study/` and `plan/` are local-only teaching and planning material, ignored by
Git; `reports/` is the deliverable directory.

## Appendix B — Configuration reference

| Variable | Default | Purpose |
| --- | --- | --- |
| `POSTGRES_USER` / `POSTGRES_DB` | `airflow` | database owner and name |
| `POSTGRES_PASSWORD` | placeholder | required; URL-safe in deploy |
| `POSTGRES_HOST_PORT` | `5435` | host mapping for PostgreSQL |
| `MINIO_ROOT_USER` / `MINIO_ROOT_PASSWORD` | `minioadmin` / placeholder | MinIO credentials |
| `MINIO_API_PORT` / `MINIO_CONSOLE_PORT` | `9000` / `9001` | host mappings |
| `MINIO_BUCKET_RAW` / `MINIO_BUCKET_PROCESSED` | `raw` / `processed` | bucket names |
| `AIRFLOW_HOST_PORT` | `8080` | Airflow UI mapping |
| `AIRFLOW_UID` | `50000` | container uid; set to `id -u` on Linux |
| `_AIRFLOW_WWW_USER_USERNAME` / `_AIRFLOW_WWW_USER_PASSWORD` | `admin` / placeholder | UI login |
| `AIRFLOW_SECRET_KEY` | placeholder | JWT/API secret, shared by containers |
| `METABASE_PORT` | `3000` | Metabase UI mapping |
| `METABASE_DB_USER` / `METABASE_DB_PASSWORD` | `metabase_ro` / placeholder | read-only warehouse role |
| `METABASE_APP_DB_USER` / `METABASE_APP_DB_PASSWORD` | `metabase_app` / placeholder | Metabase application database owner |
| `METABASE_ADMIN_EMAIL` / `METABASE_ADMIN_PASSWORD` | `admin@mini.local` / default in script | first Metabase admin |
| `MAX_REJECTED_RATIO` | `0.05` | per-file reject gate |
| `TASK_RETRIES` / `TASK_RETRY_DELAY_MINUTES` | `2` / `2` | retry policy (exponential, cap 10 min) |
| `GMAIL_USER` / `GMAIL_APP_PASSWORD` / `ALERT_EMAIL` | empty | optional local failure alerts |

## Appendix C — Reproducing the validation

```bash
# Local clean start
cp .env.example .env
docker compose up -d --build
docker compose exec airflow-scheduler python -m data_generator.generate_sales --rows 500 --seed 44
docker compose exec airflow-scheduler airflow dags trigger mini_data_platform

# Expected for seed 44
docker compose exec postgres psql -U airflow -d airflow -c \
  "SELECT input_rows, loaded_rows, rejected_rows FROM analytics.etl_run_log
   WHERE source_file LIKE 'sales_seed44_%';"
# 500 | 496 | 4

# Dashboard
docker compose exec -e METABASE_URL=http://metabase:3000 airflow-scheduler \
  python -m metabase.setup_metabase --require-data
```

CI reproduces this from an empty runner: it builds the Airflow image, pulls the
three upstream images, brings up the stack, runs the same assertions and the
integration suite, then tears everything down. Diagram sources are in
`reports/diagrams/*.mmd`; each is rendered to both SVG (crisp) and PNG (embedded
above).
