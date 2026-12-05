# data-pipeline-airflow

Production Airflow pipeline that loads raw player event data into Snowflake, transforms it via dbt, and keeps the reporting layer current for Power BI dashboards.

**Domain**: Sports betting / casino analytics  
**Stack**: Airflow 2.8 · Snowflake · dbt-snowflake · Slack · Docker  
**Data**: Daily player transactions, GGR metrics, A/B test results

---

## Architecture

```
                        ┌─────────────────────────────────────────────┐
                        │               Apache Airflow                │
                        │                                             │
  Raw Events            │  ┌──────────────┐   ┌────────────────────┐ │
  (Snowflake            │  │  Freshness   │   │  Quality Checks    │ │
   RAW layer)  ────────▶│  │  Check       │──▶│  (row count,       │ │
                        │  └──────────────┘   │   nulls, ranges)   │ │
                        │                     └────────┬───────────┘ │
                        │                              │             │
                        │                     ┌────────▼───────────┐ │
                        │                     │  Extract to        │ │
                        │                     │  Staging Layer     │ │
                        │                     └────────┬───────────┘ │
                        │                              │             │
                        │               ┌──────────────▼──────────┐  │
                        │               │      dbt Run            │  │
                        │               │  staging.* → marts.*    │  │
                        │               └──────────────┬──────────┘  │
                        │                              │             │
                        │               ┌──────────────▼──────────┐  │
                        │               │   GGR Calculator        │  │
                        │               │   (Python + Snowflake)  │  │
                        │               └──────────────┬──────────┘  │
                        └─────────────────────────────-┼─────────────┘
                                                        │
                        ┌───────────────────────────────▼─────────────┐
                        │              Snowflake                      │
                        │  RAW → STAGING → MARTS → ANALYTICS          │
                        └───────────────────────────────┬─────────────┘
                                                        │
                        ┌───────────────────────────────▼─────────────┐
                        │              Power BI                       │
                        │  Daily GGR · Player Metrics · A/B Results   │
                        └─────────────────────────────────────────────┘
                                                        │
                                                        ▼
                                                    Slack Alerts
                                            (failures + daily summary)
```

---

## DAGs

### `player_analytics_pipeline` — daily at 06:00 UTC

The main pipeline. Runs after raw transaction data lands overnight.

| Task | Type | Purpose |
|------|------|---------|
| `check_source_data_freshness` | SnowflakeOperator | Assert max(transaction_date) = yesterday |
| `extract_player_transactions` | SnowflakeOperator | INSERT INTO staging from raw layer |
| `run_dbt_staging` | BashOperator | `dbt run --select staging.*` |
| `run_dbt_marts` | BashOperator | `dbt run --select marts.*` |
| `run_dbt_tests` | BashOperator | `dbt test` |
| `calculate_daily_ggr` | PythonOperator | GGR by brand/product/country → analytics table |
| `send_success_summary` | PythonOperator | Slack summary with key metrics |

Failure at any task triggers `dag_failure_alert` via `on_failure_callback`.

### `ab_test_results_pipeline` — hourly

Tracks live A/B experiments.

| Task | Purpose |
|------|---------|
| `extract_test_exposures` | Pull exposure + conversion events for active tests |
| `calculate_significance` | Z-test / t-test per variant pair |
| `update_results_table` | MERGE results into `analytics.ab_test_results` |
| `alert_if_significant` | Slack alert when p < 0.05 and min sample reached |

---

## Local Setup

### Prerequisites

- Docker Desktop ≥ 4.x
- 4 GB RAM allocated to Docker
- `make` (optional but recommended)

### 1. Clone and configure

```bash
git clone https://github.com/dheerajdevatha/data-pipeline-airflow
cd data-pipeline-airflow
cp .env.example .env
# Edit .env — fill in your Snowflake account, user, password, Slack webhook
```

### 2. Start Airflow

```bash
# First run: initialise the DB and create the admin user
docker compose up airflow-init

# Start all services
docker compose up -d

# Check everything is healthy
docker compose ps
```

Airflow UI: http://localhost:8080  
Default login: `airflow` / `airflow` (change in .env for any shared environment)

### 3. Configure Connections

In the Airflow UI → Admin → Connections, add:

**snowflake_default**
- Conn Type: Snowflake
- Account: `<your_account>`
- Login: `<your_user>`
- Password: `<your_password>`
- Schema: `STAGING`
- Extra: `{"warehouse": "COMPUTE_WH", "database": "ANALYTICS", "role": "ANALYST_ROLE"}`

**slack_default**
- Conn Type: HTTP
- Host: `https://hooks.slack.com`
- Password: `/services/YOUR/WEBHOOK/PATH`

Alternatively, inject via environment variables:
```
AIRFLOW_CONN_SNOWFLAKE_DEFAULT=snowflake://user:pass@account/ANALYTICS/STAGING?warehouse=COMPUTE_WH&role=ANALYST_ROLE
AIRFLOW_CONN_SLACK_DEFAULT=http://:webhook_path@hooks.slack.com
```

### 4. Install Python dependencies

If running locally (not via Docker):

```bash
python -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
```

### 5. Run tests

```bash
pytest tests/ -v
```

---

## Idempotency and Backfill

Both DAGs are designed to be idempotent:

- All Snowflake writes use `INSERT OVERWRITE` or `MERGE` patterns keyed on `execution_date`
- dbt models use `unique_key` incremental strategy — re-running the same date is safe
- The GGR calculator deletes the target partition before inserting

**To backfill a date range:**

```bash
# Backfill player_analytics_pipeline for January 2025
airflow dags backfill \
  --start-date 2025-01-01 \
  --end-date 2025-01-31 \
  player_analytics_pipeline
```

Backfills run sequentially by default (`depends_on_past=False` means tasks within a run are independent, but the scheduler still respects run ordering for backfills).

---

## Project Structure

```
data-pipeline-airflow/
├── dags/
│   ├── player_analytics_pipeline.py   # Main daily pipeline
│   └── ab_test_results_pipeline.py    # A/B test hourly pipeline
├── plugins/
│   ├── operators/
│   │   └── snowflake_quality_operator.py  # Custom data quality operator
│   └── hooks/
│       └── snowflake_extended_hook.py     # Extended Snowflake hook
├── src/
│   ├── transformations/
│   │   └── ggr_calculator.py              # GGR calculation logic
│   └── utils/
│       └── alerting.py                    # Slack alert helpers
├── tests/
│   └── test_dags.py                       # DAG integrity tests
├── logs/                                  # Airflow task logs (gitignored)
├── outputs/                               # Pipeline outputs (gitignored)
├── docker-compose.yml
├── requirements.txt
├── .env.example
└── README.md
```

---

## Environment Variables

See `.env.example` for the full list. Key variables:

| Variable | Purpose |
|----------|---------|
| `SNOWFLAKE_ACCOUNT` | Snowflake account identifier (e.g. `xy12345.eu-west-1`) |
| `SNOWFLAKE_DATABASE` | Target database (`ANALYTICS`) |
| `SNOWFLAKE_WAREHOUSE` | Compute warehouse (`COMPUTE_WH`) |
| `SLACK_WEBHOOK_URL` | Incoming webhook for alerts |
| `DBT_PROFILES_DIR` | Path to dbt profiles.yml |
| `AIRFLOW_UID` | Host user UID for volume permissions (run `id -u`) |

---

## Data Quality Checks

The `SnowflakeDataQualityOperator` runs checks before any transformation:

| Check Type | What it validates |
|------------|------------------|
| `row_count` | Minimum rows loaded for the partition |
| `null_check` | No nulls in required columns |
| `freshness_check` | max(date) = expected date |
| `range_check` | Numeric columns within expected bounds |

A failed check raises `AirflowException`, blocking downstream tasks and triggering the failure alert.

---

## Contributing

1. Branch from `main`
2. Run `pytest tests/` before opening a PR
3. DAG changes must pass the DAG integrity tests (no import errors, no cycles)
4. SQL changes go in `src/transformations/` or `plugins/` — not embedded in DAG files
