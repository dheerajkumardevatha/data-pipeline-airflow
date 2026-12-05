"""
GGR Calculator
==============
Calculates daily Gross Gaming Revenue (GGR) for all brand/product/country combinations
and writes results to ANALYTICS.ANALYTICS.GGR_DAILY.

GGR = sum(stakes) - sum(wins), excluding free bets from stake calculation.

The write is partition-safe (DELETE + INSERT for the target date), so re-running
the same execution_date is always idempotent.

Called by the player_analytics_pipeline DAG via PythonOperator (TaskFlow API).
"""

from __future__ import annotations

import logging
from typing import Any

log = logging.getLogger(__name__)


def calculate_daily_ggr(
    execution_date: str,
    snowflake_conn_id: str = "snowflake_default",
) -> dict[str, Any]:
    """
    Calculate GGR for ``execution_date`` and insert into ``analytics.ggr_daily``.

    Args:
        execution_date: Date string in YYYY-MM-DD format (Airflow ``ds`` macro).
        snowflake_conn_id: Airflow connection ID for Snowflake.

    Returns:
        dict with:
            row_count (int)       — number of brand/product/country rows inserted
            total_ggr_eur (float) — total GGR in EUR across all segments
            brands_processed (list[str]) — distinct brand codes in the result
    """
    from airflow.providers.snowflake.hooks.snowflake import SnowflakeHook

    hook = SnowflakeHook(snowflake_conn_id=snowflake_conn_id)
    conn = hook.get_conn()
    cursor = conn.cursor()

    try:
        log.info("Calculating GGR for execution_date=%s", execution_date)

        # Step 1: Delete existing partition to ensure idempotency
        cursor.execute(
            """
            DELETE FROM ANALYTICS.ANALYTICS.GGR_DAILY
            WHERE ggr_date = %(execution_date)s
            """,
            {"execution_date": execution_date},
        )
        deleted_rows = cursor.rowcount
        log.info("Deleted %d existing rows for %s (idempotent overwrite)", deleted_rows, execution_date)

        # Step 2: Calculate and insert GGR by brand / product / country
        cursor.execute(
            """
            INSERT INTO ANALYTICS.ANALYTICS.GGR_DAILY (
                ggr_date,
                brand_cd,
                product_cd,
                country_cd,
                total_transactions,
                unique_players,
                total_stake_eur,
                total_win_eur,
                total_free_bet_stake_eur,
                total_ggr_eur,
                hold_pct,
                loaded_at
            )
            SELECT
                transaction_date                                         AS ggr_date,
                brand_cd,
                product_cd,
                country_cd,
                COUNT(*)                                                 AS total_transactions,
                COUNT(DISTINCT player_id)                                AS unique_players,
                -- Exclude free bets from real money stake
                SUM(CASE WHEN is_free_bet = FALSE THEN stake_amt_eur ELSE 0 END)  AS total_stake_eur,
                SUM(win_amt_eur)                                         AS total_win_eur,
                SUM(CASE WHEN is_free_bet = TRUE  THEN stake_amt_eur ELSE 0 END)  AS total_free_bet_stake_eur,
                -- GGR = real money stakes - wins
                SUM(CASE WHEN is_free_bet = FALSE THEN stake_amt_eur ELSE 0 END)
                    - SUM(win_amt_eur)                                   AS total_ggr_eur,
                -- Hold % = GGR / Stakes (NULL-safe)
                ROUND(
                    (
                        SUM(CASE WHEN is_free_bet = FALSE THEN stake_amt_eur ELSE 0 END)
                        - SUM(win_amt_eur)
                    )
                    / NULLIF(
                        SUM(CASE WHEN is_free_bet = FALSE THEN stake_amt_eur ELSE 0 END),
                        0
                    ) * 100,
                    4
                )                                                        AS hold_pct,
                CURRENT_TIMESTAMP()                                      AS loaded_at
            FROM ANALYTICS.STAGING.PLAYER_TRANSACTIONS
            WHERE transaction_date = %(execution_date)s
              AND stake_amt_eur >= 0           -- exclude refund adjustments
              AND player_id IS NOT NULL
            GROUP BY
                transaction_date,
                brand_cd,
                product_cd,
                country_cd
            HAVING COUNT(*) > 0               -- exclude empty segments
            """,
            {"execution_date": execution_date},
        )
        rows_inserted = cursor.rowcount
        conn.commit()
        log.info("Inserted %d GGR rows for %s", rows_inserted, execution_date)

        # Step 3: Fetch summary metrics for the return dict (and XCom)
        cursor.execute(
            """
            SELECT
                SUM(total_ggr_eur)              AS total_ggr_eur,
                ARRAY_AGG(DISTINCT brand_cd)    AS brands
            FROM ANALYTICS.ANALYTICS.GGR_DAILY
            WHERE ggr_date = %(execution_date)s
            """,
            {"execution_date": execution_date},
        )
        summary_row = cursor.fetchone()
        total_ggr_eur: float = float(summary_row[0]) if summary_row and summary_row[0] else 0.0
        brands_raw = summary_row[1] if summary_row else []

        # Snowflake ARRAY_AGG returns a Python list or a JSON string depending on connector version
        if isinstance(brands_raw, str):
            import json
            brands: list[str] = json.loads(brands_raw)
        elif isinstance(brands_raw, list):
            brands = brands_raw
        else:
            brands = []

        result = {
            "execution_date": execution_date,
            "row_count": rows_inserted,
            "total_ggr_eur": total_ggr_eur,
            "brands_processed": sorted(brands),
        }

        log.info(
            "GGR summary: date=%s rows=%d total_ggr=%.2f brands=%s",
            execution_date,
            rows_inserted,
            total_ggr_eur,
            brands,
        )
        return result

    except Exception as exc:
        conn.rollback()
        log.exception("GGR calculation failed for %s: %s", execution_date, exc)
        raise
    finally:
        cursor.close()
        conn.close()


def get_ggr_trend(
    snowflake_conn_id: str,
    start_date: str,
    end_date: str,
    brand_cd: str | None = None,
) -> list[dict[str, Any]]:
    """
    Utility function: returns daily GGR trend data for a date range.

    Useful for ad-hoc analysis and reporting scripts.

    Args:
        snowflake_conn_id: Airflow connection ID.
        start_date: Start date inclusive (YYYY-MM-DD).
        end_date: End date inclusive (YYYY-MM-DD).
        brand_cd: Optional brand filter.

    Returns:
        List of dicts with ggr_date, total_stake_eur, total_win_eur, total_ggr_eur, hold_pct.
    """
    from airflow.providers.snowflake.hooks.snowflake import SnowflakeHook

    brand_filter = f"AND brand_cd = '{brand_cd}'" if brand_cd else ""
    sql = f"""
        SELECT
            ggr_date,
            SUM(total_stake_eur)        AS total_stake_eur,
            SUM(total_win_eur)          AS total_win_eur,
            SUM(total_ggr_eur)          AS total_ggr_eur,
            ROUND(
                SUM(total_ggr_eur) / NULLIF(SUM(total_stake_eur), 0) * 100, 2
            )                           AS hold_pct
        FROM ANALYTICS.ANALYTICS.GGR_DAILY
        WHERE ggr_date BETWEEN '{start_date}' AND '{end_date}'
        {brand_filter}
        GROUP BY ggr_date
        ORDER BY ggr_date
    """
    hook = SnowflakeHook(snowflake_conn_id=snowflake_conn_id)
    rows = hook.get_records(sql)
    return [
        {
            "ggr_date": str(row[0]),
            "total_stake_eur": float(row[1] or 0),
            "total_win_eur": float(row[2] or 0),
            "total_ggr_eur": float(row[3] or 0),
            "hold_pct": float(row[4] or 0),
        }
        for row in rows
    ]
