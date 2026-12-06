# data-pipeline-airflow

Production Airflow 2.x pipeline — raw player events to Snowflake staging to dbt transformation to Power BI refresh.

The DAG structure here mirrors the daily analytics pipeline at Entain: source freshness check, staging load, dbt run, quality validation, dashboard refresh, Slack summary. The pipeline runs at 06:00 UTC so analysis-ready data is in dashboards before the business day starts in the UK.

---

## Architecture

```
Snowflake raw layer (events land here overnight)
         ↓
check_source_data_freshness    ← fails fast if yesterday's data hasn't landed
         ↓
extract_player_transactions    ← INSERT INTO staging from raw, partitioned by date
         ↓
run_dbt_staging                ← dbt run --select staging.*
         ↓
run_dbt_marts                  ← dbt run --select marts.*
         ↓
run_dbt_tests                  ← dbt test (fails pipeline if data quality breaks)
         ↓
calculate_daily_ggr            ← DELETE + INSERT for idempotency, XCom for metrics
         ↓
trigger_dashboard_refresh      ← Power BI REST API
         ↓
send_slack_summary             ← row counts, GGR, any anomalies
```

---

## Two DAGs

**`player_analytics_pipeline`** — daily at 06:00 UTC. The main pipeline. Everything that needs to be ready before the business day.

**`ab_test_results_pipeline`** — hourly. Extracts test exposure and conversion data, calculates significance, updates the results table, alerts if any test crosses the 95% P(B>A) threshold. This was the DAG that made it possible to monitor 587 campaigns without manual checking.

---

## Idempotency

Every write operation is designed to be re-runnable without producing duplicates:

- Staging: `INSERT OVERWRITE` keyed on execution date
- GGR calculations: `DELETE WHERE date = {execution_date}` then `INSERT`
- A/B test results: `MERGE` on (date, experiment_id, variant)

Airflow backfills are common. If a pipeline fails and re-runs for the same date, the output should be the same as if it had run once.

---

## Custom operators

**`SnowflakeDataQualityOperator`** — runs configurable checks against Snowflake: row count within expected range, null rate below threshold, freshness (max date = yesterday), value range. Fails the task with structured output if any check fails. Used after every staging load.

**`SnowflakeExtendedHook`** — extends the standard Snowflake hook with `get_dataframe()`, `execute_many()`, and tenacity-based exponential backoff on transient connection errors.

---

## Running locally

```bash
cp .env.example .env  # fill in your credentials
docker-compose up -d
# Airflow UI at http://localhost:8080 (admin/admin)
```

---

## Stack
Apache Airflow 2.8 · Snowflake · dbt · Python · Docker · Slack API
