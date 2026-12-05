"""
SnowflakeDataQualityOperator

A custom Airflow operator that runs configurable data quality checks against Snowflake
and fails the task (with structured logging) if any check does not pass.

Supported check types:
  - row_count    : assert COUNT(*) >= min_count for a given filter
  - null_check   : assert no NULLs in specified columns
  - freshness    : assert max(date_column) = expected_date
  - range_check  : assert all values in [min_value, max_value]

Usage example in a DAG::

    quality_gate = SnowflakeDataQualityOperator(
        task_id="quality_gate_transactions",
        snowflake_conn_id="snowflake_default",
        table="ANALYTICS.STAGING.PLAYER_TRANSACTIONS",
        checks=[
            {"type": "row_count",   "filter": "transaction_date = '{{ ds }}'", "min_count": 1000},
            {"type": "null_check",  "columns": ["player_id", "transaction_id", "stake_amt_eur"]},
            {"type": "freshness",   "date_column": "transaction_date", "expected_date": "{{ ds }}"},
            {"type": "range_check", "column": "stake_amt_eur", "min_value": 0, "max_value": 100000},
        ],
    )
"""

from __future__ import annotations

import logging
from typing import Any, Sequence

from airflow.exceptions import AirflowException
from airflow.models import BaseOperator
from airflow.providers.snowflake.hooks.snowflake import SnowflakeHook

log = logging.getLogger(__name__)


class SnowflakeDataQualityOperator(BaseOperator):
    """
    Runs a list of data quality checks on a Snowflake table.

    :param snowflake_conn_id: Airflow connection ID for Snowflake
    :param table: Fully-qualified table name (DATABASE.SCHEMA.TABLE)
    :param checks: List of check definitions (see module docstring for structure)
    :param fail_on_first: If True, stops at the first failed check.
                          If False, runs all checks and reports all failures.
    """

    template_fields: Sequence[str] = ("table", "checks")
    ui_color = "#e8f5e9"

    def __init__(
        self,
        *,
        snowflake_conn_id: str = "snowflake_default",
        table: str,
        checks: list[dict[str, Any]],
        fail_on_first: bool = False,
        **kwargs: Any,
    ) -> None:
        super().__init__(**kwargs)
        self.snowflake_conn_id = snowflake_conn_id
        self.table = table
        self.checks = checks
        self.fail_on_first = fail_on_first

    def execute(self, context: dict) -> dict:
        """
        Runs all configured checks. Raises AirflowException if any fail.
        Returns a summary dict (pushed to XCom automatically).
        """
        hook = SnowflakeHook(snowflake_conn_id=self.snowflake_conn_id)
        failures: list[str] = []
        passed: int = 0

        for i, check in enumerate(self.checks):
            check_type = check.get("type")
            log.info("Running check %d/%d: type=%s table=%s", i + 1, len(self.checks), check_type, self.table)

            try:
                if check_type == "row_count":
                    result = self._check_row_count(hook, check)
                elif check_type == "null_check":
                    result = self._check_nulls(hook, check)
                elif check_type == "freshness":
                    result = self._check_freshness(hook, check)
                elif check_type == "range_check":
                    result = self._check_range(hook, check)
                else:
                    raise AirflowException(f"Unknown check type: '{check_type}'")

                if result["passed"]:
                    log.info("✅ Check passed: %s — %s", check_type, result.get("message", ""))
                    passed += 1
                else:
                    msg = f"❌ Check failed [{check_type}]: {result.get('message', 'no details')}"
                    log.error(msg)
                    failures.append(msg)
                    if self.fail_on_first:
                        raise AirflowException(msg)

            except AirflowException:
                raise
            except Exception as exc:
                msg = f"❌ Check error [{check_type}]: {exc}"
                log.exception(msg)
                failures.append(msg)
                if self.fail_on_first:
                    raise AirflowException(msg) from exc

        summary = {
            "table": self.table,
            "total_checks": len(self.checks),
            "passed": passed,
            "failed": len(failures),
            "failures": failures,
        }

        if failures:
            failure_summary = "\n".join(failures)
            raise AirflowException(
                f"Data quality checks failed for {self.table} "
                f"({len(failures)}/{len(self.checks)} checks failed):\n{failure_summary}"
            )

        log.info("All %d data quality checks passed for %s", passed, self.table)
        return summary

    # ------------------------------------------------------------------
    # Check implementations
    # ------------------------------------------------------------------

    def _check_row_count(self, hook: SnowflakeHook, check: dict) -> dict:
        """
        Asserts COUNT(*) >= min_count, optionally filtered by a WHERE clause.

        Check config:
            type: row_count
            filter: "transaction_date = '2025-01-01'"  # optional
            min_count: 1000
        """
        min_count = check.get("min_count", 1)
        where_clause = f"WHERE {check['filter']}" if check.get("filter") else ""
        sql = f"SELECT COUNT(*) FROM {self.table} {where_clause}"

        rows = hook.get_records(sql)
        actual_count = rows[0][0] if rows else 0

        passed = actual_count >= min_count
        return {
            "passed": passed,
            "message": (
                f"row_count={actual_count:,} {'≥' if passed else '<'} min_count={min_count:,}"
                + (f" (filter: {check['filter']})" if check.get("filter") else "")
            ),
        }

    def _check_nulls(self, hook: SnowflakeHook, check: dict) -> dict:
        """
        Asserts that the specified columns contain no NULL values.

        Check config:
            type: null_check
            columns: ["player_id", "transaction_id"]
            filter: "transaction_date = '2025-01-01'"  # optional
        """
        columns: list[str] = check.get("columns", [])
        if not columns:
            return {"passed": True, "message": "no columns specified — skipped"}

        where_clause = f"AND {check['filter']}" if check.get("filter") else ""
        null_checks = " OR ".join(f"{col} IS NULL" for col in columns)
        sql = f"SELECT COUNT(*) FROM {self.table} WHERE ({null_checks}) {where_clause}"

        rows = hook.get_records(sql)
        null_count = rows[0][0] if rows else 0

        passed = null_count == 0
        return {
            "passed": passed,
            "message": (
                f"null_count={null_count:,} in columns [{', '.join(columns)}]"
            ),
        }

    def _check_freshness(self, hook: SnowflakeHook, check: dict) -> dict:
        """
        Asserts that max(date_column) equals the expected date.

        Check config:
            type: freshness
            date_column: "transaction_date"
            expected_date: "2025-01-01"
        """
        date_col = check["date_column"]
        expected = check["expected_date"]

        sql = f"SELECT MAX({date_col})::DATE FROM {self.table}"
        rows = hook.get_records(sql)
        latest = str(rows[0][0]) if rows and rows[0][0] else None

        passed = latest == expected
        return {
            "passed": passed,
            "message": f"max({date_col})={latest}, expected={expected}",
        }

    def _check_range(self, hook: SnowflakeHook, check: dict) -> dict:
        """
        Asserts all values in a column fall within [min_value, max_value].

        Check config:
            type: range_check
            column: "stake_amt_eur"
            min_value: 0
            max_value: 100000
            filter: "transaction_date = '2025-01-01'"  # optional
        """
        column = check["column"]
        min_val = check.get("min_value")
        max_val = check.get("max_value")
        where_clause = f"WHERE {check['filter']}" if check.get("filter") else "WHERE 1=1"

        conditions = []
        if min_val is not None:
            conditions.append(f"{column} < {min_val}")
        if max_val is not None:
            conditions.append(f"{column} > {max_val}")

        if not conditions:
            return {"passed": True, "message": "no range bounds specified — skipped"}

        out_of_range_filter = " OR ".join(conditions)
        base_where = "WHERE" if not check.get("filter") else f"WHERE {check['filter']} AND"
        sql = f"SELECT COUNT(*) FROM {self.table} {base_where} ({out_of_range_filter})"

        rows = hook.get_records(sql)
        violation_count = rows[0][0] if rows else 0

        passed = violation_count == 0
        return {
            "passed": passed,
            "message": (
                f"{violation_count:,} rows out of range [{min_val}, {max_val}] in column '{column}'"
            ),
        }
