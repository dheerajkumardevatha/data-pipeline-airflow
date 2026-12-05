"""
DAG: player_analytics_pipeline
Schedule: daily at 06:00 UTC
Description: Loads player transaction data from raw layer, runs data quality checks,
             transforms via dbt, calculates GGR, and refreshes the reporting layer.

Idempotency: All writes use partition-keyed MERGE/INSERT OVERWRITE — safe to re-run.
Backfill:    airflow dags backfill --start-date 2025-01-01 --end-date 2025-01-31 player_analytics_pipeline
"""

from __future__ import annotations

import logging
from datetime import datetime, timedelta

from airflow.decorators import dag, task
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator
from airflow.providers.snowflake.operators.snowflake import SnowflakeOperator
from airflow.utils.dates import days_ago

from src.transformations.ggr_calculator import calculate_daily_ggr
from src.utils.alerting import dag_failure_alert, success_summary

log = logging.getLogger(__name__)

SNOWFLAKE_CONN_ID = "snowflake_default"
DBT_PROJECT_DIR = "{{ var.value.get('dbt_project_dir', '/opt/airflow/dbt') }}"
DBT_PROFILES_DIR = "{{ var.value.get('dbt_profiles_dir', '/opt/airflow/dbt_profiles') }}"

DEFAULT_ARGS = {
    "owner": "data-engineering",
    "depends_on_past": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
    "retry_exponential_backoff": True,
    "max_retry_delay": timedelta(minutes=30),
    "on_failure_callback": dag_failure_alert,
    "email_on_failure": False,
    "email_on_retry": False,
}


@dag(
    dag_id="player_analytics_pipeline",
    description="Daily player transaction pipeline: raw → staging → marts → GGR analytics",
    schedule_interval="0 6 * * *",
    start_date=days_ago(1),
    catchup=False,
    max_active_runs=1,
    default_args=DEFAULT_ARGS,
    tags=["player-analytics", "daily", "snowflake", "dbt"],
    doc_md=__doc__,
)
def player_analytics_pipeline():

    # ------------------------------------------------------------------
    # Task 1: Assert source data freshness before doing any work
    # Fails fast if the upstream raw layer hasn't landed yet.
    # ------------------------------------------------------------------
    check_source_data_freshness = SnowflakeOperator(
        task_id="check_source_data_freshness",
        snowflake_conn_id=SNOWFLAKE_CONN_ID,
        sql="""
            -- Verify that raw transaction data for yesterday has landed.
            -- Raises a Snowflake error (via ASSERT) if the check fails.
            DECLARE
                latest_date DATE;
                expected_date DATE := DATEADD(day, -1, CURRENT_DATE());
            BEGIN
                SELECT MAX(transaction_date)
                INTO :latest_date
                FROM ANALYTICS.RAW.PLAYER_TRANSACTIONS;

                IF (latest_date < expected_date) THEN
                    RAISE STATEMENT_ERROR -20001 CONCAT(
                        'Source data not fresh. Expected: ',
                        expected_date::STRING,
                        ' | Got: ',
                        COALESCE(latest_date::STRING, 'NULL')
                    );
                END IF;
            END;
        """,
        autocommit=True,
    )

    # ------------------------------------------------------------------
    # Task 2: Extract yesterday's transactions into staging
    # Uses INSERT OVERWRITE on the partition to stay idempotent.
    # ------------------------------------------------------------------
    extract_player_transactions = SnowflakeOperator(
        task_id="extract_player_transactions",
        snowflake_conn_id=SNOWFLAKE_CONN_ID,
        sql="""
            -- Overwrite yesterday's staging partition (idempotent re-runs)
            INSERT OVERWRITE INTO ANALYTICS.STAGING.PLAYER_TRANSACTIONS (
                transaction_id,
                player_id,
                brand_cd,
                product_cd,
                country_cd,
                transaction_date,
                transaction_tmsp,
                stake_amt_eur,
                win_amt_eur,
                currency_cd,
                channel_cd,
                is_free_bet,
                loaded_at
            )
            SELECT
                transaction_id,
                player_id,
                brand_cd,
                product_cd,
                country_cd,
                transaction_date,
                transaction_tmsp,
                stake_amt_eur,
                win_amt_eur,
                currency_cd,
                channel_cd,
                is_free_bet,
                CURRENT_TIMESTAMP() AS loaded_at
            FROM ANALYTICS.RAW.PLAYER_TRANSACTIONS
            WHERE transaction_date = DATEADD(day, -1, CURRENT_DATE())
              AND transaction_id IS NOT NULL
              AND player_id IS NOT NULL;
        """,
        autocommit=True,
    )

    # ------------------------------------------------------------------
    # Task 3: dbt staging models
    # Cleans and standardises the raw data.
    # ------------------------------------------------------------------
    run_dbt_staging = BashOperator(
        task_id="run_dbt_staging",
        bash_command=(
            "dbt run "
            "--select staging.* "
            f"--project-dir {DBT_PROJECT_DIR} "
            f"--profiles-dir {DBT_PROFILES_DIR} "
            "--vars '{\"execution_date\": \"{{ ds }}\"}' "
            "--no-write-json"
        ),
        env={
            "DBT_TARGET": "{{ var.value.get('dbt_target', 'dev') }}",
        },
    )

    # ------------------------------------------------------------------
    # Task 4: dbt mart models
    # Builds the final reporting layer.
    # ------------------------------------------------------------------
    run_dbt_marts = BashOperator(
        task_id="run_dbt_marts",
        bash_command=(
            "dbt run "
            "--select marts.* "
            f"--project-dir {DBT_PROJECT_DIR} "
            f"--profiles-dir {DBT_PROFILES_DIR} "
            "--vars '{\"execution_date\": \"{{ ds }}\"}' "
            "--no-write-json"
        ),
        env={
            "DBT_TARGET": "{{ var.value.get('dbt_target', 'dev') }}",
        },
    )

    # ------------------------------------------------------------------
    # Task 5: dbt tests
    # Runs all dbt schema + data tests. Fails the DAG if any test fails.
    # ------------------------------------------------------------------
    run_dbt_tests = BashOperator(
        task_id="run_dbt_tests",
        bash_command=(
            "dbt test "
            "--select staging.* marts.* "
            f"--project-dir {DBT_PROJECT_DIR} "
            f"--profiles-dir {DBT_PROFILES_DIR} "
            "--no-write-json"
        ),
        env={
            "DBT_TARGET": "{{ var.value.get('dbt_target', 'dev') }}",
        },
    )

    # ------------------------------------------------------------------
    # Task 6: Calculate daily GGR and persist to analytics layer
    # ------------------------------------------------------------------
    @task(task_id="calculate_daily_ggr")
    def run_calculate_daily_ggr(ds: str | None = None, **context) -> dict:
        """
        Calls the GGR calculator for the execution date.
        Returns a summary dict pushed to XCom for the success alert.
        """
        execution_date = ds  # Airflow injects this as YYYY-MM-DD
        log.info("Calculating GGR for %s", execution_date)

        result = calculate_daily_ggr(
            execution_date=execution_date,
            snowflake_conn_id=SNOWFLAKE_CONN_ID,
        )

        log.info(
            "GGR calculation complete: rows=%d, total_ggr_eur=%.2f, brands=%s",
            result["row_count"],
            result["total_ggr_eur"],
            result["brands_processed"],
        )
        return result

    ggr_result = run_calculate_daily_ggr()

    # ------------------------------------------------------------------
    # Task 7: Send success summary to Slack
    # ------------------------------------------------------------------
    @task(task_id="send_success_summary")
    def send_pipeline_success_summary(ggr_metrics: dict, ds: str | None = None, **context) -> None:
        """Posts a daily summary to Slack with key GGR metrics."""
        success_summary(
            dag_id="player_analytics_pipeline",
            metrics={
                "execution_date": ds,
                "ggr_rows": ggr_metrics.get("row_count", 0),
                "total_ggr_eur": ggr_metrics.get("total_ggr_eur", 0.0),
                "brands_processed": ggr_metrics.get("brands_processed", []),
            },
        )

    summary = send_pipeline_success_summary(ggr_result)

    # ------------------------------------------------------------------
    # Task dependency graph
    # ------------------------------------------------------------------
    (
        check_source_data_freshness
        >> extract_player_transactions
        >> run_dbt_staging
        >> run_dbt_marts
        >> run_dbt_tests
        >> ggr_result
        >> summary
    )


# Instantiate the DAG
player_analytics_pipeline_dag = player_analytics_pipeline()
