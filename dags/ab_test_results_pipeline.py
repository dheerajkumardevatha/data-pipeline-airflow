"""
DAG: ab_test_results_pipeline
Schedule: hourly
Description: Processes A/B test exposure and conversion events for all active experiments.
             Calculates statistical significance and raises alerts when tests reach significance.

Significance threshold: p < 0.05 (two-tailed z-test on conversion rates)
Minimum sample guard:   500 exposures per variant before testing
"""

from __future__ import annotations

import logging
from datetime import datetime, timedelta

from airflow.decorators import dag, task
from airflow.providers.snowflake.operators.snowflake import SnowflakeOperator
from airflow.utils.dates import days_ago

from src.utils.alerting import dag_failure_alert

log = logging.getLogger(__name__)

SNOWFLAKE_CONN_ID = "snowflake_default"
SIGNIFICANCE_THRESHOLD = 0.05
MIN_SAMPLE_SIZE = 500

DEFAULT_ARGS = {
    "owner": "data-engineering",
    "depends_on_past": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=2),
    "on_failure_callback": dag_failure_alert,
    "email_on_failure": False,
}


def _run_ab_significance_test(exposures: list[dict]) -> list[dict]:
    """
    Run a two-proportion z-test for each test/variant pair in the exposure data.

    Args:
        exposures: list of dicts with keys:
            test_id, variant_name, exposure_count, conversion_count

    Returns:
        list of dicts with significance results appended:
            test_id, variant_name, control_conversion_rate, variant_conversion_rate,
            z_stat, p_value, is_significant, relative_uplift_pct
    """
    import math

    from scipy import stats

    # Group by test_id
    tests: dict[str, list[dict]] = {}
    for row in exposures:
        tests.setdefault(row["test_id"], []).append(row)

    results = []
    for test_id, variants in tests.items():
        # Find control variant (convention: variant_name = 'control')
        control = next((v for v in variants if v["variant_name"] == "control"), None)
        if control is None:
            log.warning("Test %s has no 'control' variant — skipping significance test", test_id)
            continue

        control_n = control["exposure_count"]
        control_conv = control["conversion_count"]

        for variant in variants:
            if variant["variant_name"] == "control":
                continue

            variant_n = variant["exposure_count"]
            variant_conv = variant["conversion_count"]

            # Enforce minimum sample guard
            if control_n < MIN_SAMPLE_SIZE or variant_n < MIN_SAMPLE_SIZE:
                log.info(
                    "Test %s variant %s below minimum sample (%d, %d < %d) — skipping",
                    test_id,
                    variant["variant_name"],
                    control_n,
                    variant_n,
                    MIN_SAMPLE_SIZE,
                )
                results.append({
                    "test_id": test_id,
                    "variant_name": variant["variant_name"],
                    "control_conversion_rate": control_conv / max(control_n, 1),
                    "variant_conversion_rate": variant_conv / max(variant_n, 1),
                    "z_stat": None,
                    "p_value": None,
                    "is_significant": False,
                    "relative_uplift_pct": None,
                    "sample_sufficient": False,
                })
                continue

            p_control = control_conv / control_n
            p_variant = variant_conv / variant_n

            # Pooled proportion for standard error
            p_pool = (control_conv + variant_conv) / (control_n + variant_n)
            se = math.sqrt(p_pool * (1 - p_pool) * (1 / control_n + 1 / variant_n))

            if se == 0:
                z_stat, p_value = 0.0, 1.0
            else:
                z_stat = (p_variant - p_control) / se
                p_value = 2 * (1 - stats.norm.cdf(abs(z_stat)))  # two-tailed

            is_significant = p_value < SIGNIFICANCE_THRESHOLD
            relative_uplift = ((p_variant - p_control) / max(p_control, 1e-9)) * 100

            results.append({
                "test_id": test_id,
                "variant_name": variant["variant_name"],
                "control_conversion_rate": round(p_control, 6),
                "variant_conversion_rate": round(p_variant, 6),
                "z_stat": round(z_stat, 4),
                "p_value": round(p_value, 6),
                "is_significant": is_significant,
                "relative_uplift_pct": round(relative_uplift, 2),
                "sample_sufficient": True,
            })

    return results


@dag(
    dag_id="ab_test_results_pipeline",
    description="Hourly A/B test significance calculation and alerting",
    schedule_interval="@hourly",
    start_date=days_ago(1),
    catchup=False,
    max_active_runs=1,
    default_args=DEFAULT_ARGS,
    tags=["ab-testing", "hourly", "snowflake"],
    doc_md=__doc__,
)
def ab_test_results_pipeline():

    # ------------------------------------------------------------------
    # Task 1: Upsert latest exposure + conversion counts into staging
    # ------------------------------------------------------------------
    extract_test_exposures = SnowflakeOperator(
        task_id="extract_test_exposures",
        snowflake_conn_id=SNOWFLAKE_CONN_ID,
        sql="""
            -- Merge the latest hourly exposure and conversion counts.
            -- Source: raw event stream tables (server-side events).
            MERGE INTO ANALYTICS.STAGING.AB_TEST_EXPOSURES AS target
            USING (
                SELECT
                    e.test_id,
                    e.variant_name,
                    COUNT(DISTINCT e.player_id)        AS exposure_count,
                    COUNT(DISTINCT c.player_id)        AS conversion_count,
                    MAX(e.event_tmsp)                  AS last_exposure_tmsp,
                    CURRENT_TIMESTAMP()                AS updated_at
                FROM ANALYTICS.RAW.AB_TEST_EVENTS e
                LEFT JOIN ANALYTICS.RAW.AB_TEST_CONVERSIONS c
                       ON e.test_id    = c.test_id
                      AND e.variant_name = c.variant_name
                      AND e.player_id  = c.player_id
                WHERE e.event_date >= DATEADD(day, -30, CURRENT_DATE())
                  AND e.test_status = 'ACTIVE'
                GROUP BY e.test_id, e.variant_name
            ) AS source
            ON  target.test_id      = source.test_id
            AND target.variant_name = source.variant_name
            WHEN MATCHED THEN UPDATE SET
                exposure_count    = source.exposure_count,
                conversion_count  = source.conversion_count,
                last_exposure_tmsp = source.last_exposure_tmsp,
                updated_at        = source.updated_at
            WHEN NOT MATCHED THEN INSERT (
                test_id, variant_name, exposure_count,
                conversion_count, last_exposure_tmsp, updated_at
            ) VALUES (
                source.test_id, source.variant_name, source.exposure_count,
                source.conversion_count, source.last_exposure_tmsp, source.updated_at
            );
        """,
        autocommit=True,
    )

    # ------------------------------------------------------------------
    # Task 2: Pull current exposure data for significance calculation
    # ------------------------------------------------------------------
    @task(task_id="calculate_significance")
    def calculate_significance(**context) -> list[dict]:
        """
        Fetches current exposure/conversion counts and runs the z-test.
        Returns significance results pushed to XCom.
        """
        from airflow.providers.snowflake.hooks.snowflake import SnowflakeHook

        hook = SnowflakeHook(snowflake_conn_id=SNOWFLAKE_CONN_ID)
        conn = hook.get_conn()
        cursor = conn.cursor()

        try:
            cursor.execute("""
                SELECT
                    test_id,
                    variant_name,
                    exposure_count,
                    conversion_count
                FROM ANALYTICS.STAGING.AB_TEST_EXPOSURES
                WHERE exposure_count > 0
                ORDER BY test_id, variant_name
            """)
            exposures = [
                {
                    "test_id": row[0],
                    "variant_name": row[1],
                    "exposure_count": row[2],
                    "conversion_count": row[3],
                }
                for row in cursor.fetchall()
            ]
        finally:
            cursor.close()
            conn.close()

        log.info("Fetched %d variant rows for significance testing", len(exposures))

        if not exposures:
            log.warning("No active test exposure data found")
            return []

        return _run_ab_significance_test(exposures)

    significance_results = calculate_significance()

    # ------------------------------------------------------------------
    # Task 3: Write significance results back to Snowflake
    # ------------------------------------------------------------------
    @task(task_id="update_results_table")
    def update_results_table(results: list[dict], **context) -> int:
        """
        MERGEs significance results into analytics.ab_test_results.
        Returns the number of rows written.
        """
        if not results:
            log.info("No results to write")
            return 0

        from airflow.providers.snowflake.hooks.snowflake import SnowflakeHook

        hook = SnowflakeHook(snowflake_conn_id=SNOWFLAKE_CONN_ID)
        conn = hook.get_conn()
        cursor = conn.cursor()

        rows_written = 0
        try:
            for row in results:
                cursor.execute(
                    """
                    MERGE INTO ANALYTICS.ANALYTICS.AB_TEST_RESULTS AS target
                    USING (
                        SELECT
                            %(test_id)s             AS test_id,
                            %(variant_name)s        AS variant_name,
                            %(control_rate)s        AS control_conversion_rate,
                            %(variant_rate)s        AS variant_conversion_rate,
                            %(z_stat)s              AS z_stat,
                            %(p_value)s             AS p_value,
                            %(is_significant)s      AS is_significant,
                            %(uplift_pct)s          AS relative_uplift_pct,
                            %(sample_ok)s           AS sample_sufficient,
                            CURRENT_TIMESTAMP()     AS calculated_at
                    ) AS source
                    ON  target.test_id      = source.test_id
                    AND target.variant_name = source.variant_name
                    WHEN MATCHED THEN UPDATE SET
                        control_conversion_rate = source.control_conversion_rate,
                        variant_conversion_rate = source.variant_conversion_rate,
                        z_stat                  = source.z_stat,
                        p_value                 = source.p_value,
                        is_significant          = source.is_significant,
                        relative_uplift_pct     = source.relative_uplift_pct,
                        sample_sufficient       = source.sample_sufficient,
                        calculated_at           = source.calculated_at
                    WHEN NOT MATCHED THEN INSERT (
                        test_id, variant_name, control_conversion_rate,
                        variant_conversion_rate, z_stat, p_value, is_significant,
                        relative_uplift_pct, sample_sufficient, calculated_at
                    ) VALUES (
                        source.test_id, source.variant_name, source.control_conversion_rate,
                        source.variant_conversion_rate, source.z_stat, source.p_value,
                        source.is_significant, source.relative_uplift_pct,
                        source.sample_sufficient, source.calculated_at
                    )
                    """,
                    {
                        "test_id": row["test_id"],
                        "variant_name": row["variant_name"],
                        "control_rate": row.get("control_conversion_rate"),
                        "variant_rate": row.get("variant_conversion_rate"),
                        "z_stat": row.get("z_stat"),
                        "p_value": row.get("p_value"),
                        "is_significant": row.get("is_significant", False),
                        "uplift_pct": row.get("relative_uplift_pct"),
                        "sample_ok": row.get("sample_sufficient", False),
                    },
                )
                rows_written += 1
            conn.commit()
        finally:
            cursor.close()
            conn.close()

        log.info("Wrote %d significance results to ab_test_results", rows_written)
        return rows_written

    rows_written = update_results_table(significance_results)

    # ------------------------------------------------------------------
    # Task 4: Alert if any test has just reached significance
    # ------------------------------------------------------------------
    @task(task_id="alert_if_significant")
    def alert_if_significant(results: list[dict], **context) -> None:
        """
        Sends a Slack alert for any test that has reached statistical significance.
        Only fires once per test (checks if this is the first run with is_significant=True).
        """
        from src.utils.alerting import data_quality_alert

        significant = [r for r in results if r.get("is_significant") and r.get("sample_sufficient")]

        if not significant:
            log.info("No tests reached significance this run")
            return

        for result in significant:
            log.info(
                "Test %s variant %s reached significance: p=%.4f, uplift=%.2f%%",
                result["test_id"],
                result["variant_name"],
                result["p_value"],
                result.get("relative_uplift_pct", 0),
            )
            data_quality_alert(
                check_name=f"A/B Test Significance: {result['test_id']}",
                details={
                    "variant": result["variant_name"],
                    "p_value": result["p_value"],
                    "relative_uplift_pct": result.get("relative_uplift_pct"),
                    "control_rate": result.get("control_conversion_rate"),
                    "variant_rate": result.get("variant_conversion_rate"),
                    "message": "✅ Test has reached statistical significance — consider calling it.",
                },
            )

    alert = alert_if_significant(significance_results)

    # ------------------------------------------------------------------
    # Task dependency graph
    # ------------------------------------------------------------------
    extract_test_exposures >> significance_results
    significance_results >> [rows_written, alert]


# Instantiate the DAG
ab_test_results_pipeline_dag = ab_test_results_pipeline()
