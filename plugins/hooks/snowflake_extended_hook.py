"""
SnowflakeExtendedHook

Extends the standard Airflow SnowflakeHook with:
  - get_dataframe(sql)      : executes SQL and returns a pandas DataFrame
  - execute_many(sql_list)  : runs a list of SQL statements in a single connection
  - Retry logic via tenacity with exponential backoff on transient errors

Usage::

    from plugins.hooks.snowflake_extended_hook import SnowflakeExtendedHook

    hook = SnowflakeExtendedHook(snowflake_conn_id="snowflake_default")
    df = hook.get_dataframe("SELECT * FROM analytics.marts.ggr_daily WHERE ggr_date = '2025-01-01'")
"""

from __future__ import annotations

import logging
from typing import Any

import pandas as pd
from airflow.providers.snowflake.hooks.snowflake import SnowflakeHook
from tenacity import (
    retry,
    retry_if_exception_type,
    stop_after_attempt,
    wait_exponential,
)

log = logging.getLogger(__name__)

# Errors that are transient and safe to retry
_RETRYABLE_ERRORS = (
    ConnectionError,
    TimeoutError,
    OSError,
)

try:
    from snowflake.connector.errors import DatabaseError, OperationalError, ProgrammingError

    _RETRYABLE_ERRORS = (*_RETRYABLE_ERRORS, OperationalError)  # type: ignore[assignment]
except ImportError:
    # snowflake-connector-python not installed — tests can still import this module
    pass


def _is_transient(exc: BaseException) -> bool:
    """Returns True for errors that are worth retrying."""
    transient_messages = (
        "connection timed out",
        "network error",
        "session expired",
        "connection was forcibly closed",
        "warehouse is suspended",
    )
    msg = str(exc).lower()
    return any(phrase in msg for phrase in transient_messages) or isinstance(exc, _RETRYABLE_ERRORS)


class SnowflakeExtendedHook(SnowflakeHook):
    """
    Extended Snowflake hook that adds DataFrame support and batch execution.

    :param snowflake_conn_id: Airflow connection ID
    :param max_retries: Max retry attempts for transient errors (default: 3)
    :param retry_wait_min: Minimum seconds between retries (default: 2)
    :param retry_wait_max: Maximum seconds between retries (default: 30)
    """

    conn_name_attr = "snowflake_conn_id"
    default_conn_name = "snowflake_default"
    conn_type = "snowflake"
    hook_name = "Snowflake Extended"

    def __init__(
        self,
        *,
        snowflake_conn_id: str = "snowflake_default",
        max_retries: int = 3,
        retry_wait_min: int = 2,
        retry_wait_max: int = 30,
        **kwargs: Any,
    ) -> None:
        super().__init__(snowflake_conn_id=snowflake_conn_id, **kwargs)
        self.max_retries = max_retries
        self.retry_wait_min = retry_wait_min
        self.retry_wait_max = retry_wait_max

    def get_dataframe(
        self,
        sql: str,
        parameters: dict | None = None,
    ) -> pd.DataFrame:
        """
        Executes SQL and returns the result as a pandas DataFrame.

        Retries automatically on transient connection errors with exponential backoff.

        :param sql: SQL query string
        :param parameters: Optional dict of bind parameters (uses %(key)s syntax)
        :returns: pandas DataFrame with column names from the cursor description
        :raises AirflowException: on query failure after all retries exhausted
        """
        log.debug("get_dataframe: executing SQL (first 200 chars): %s", sql[:200])

        @retry(
            retry=retry_if_exception_type(tuple(_RETRYABLE_ERRORS)),
            stop=stop_after_attempt(self.max_retries),
            wait=wait_exponential(
                multiplier=1,
                min=self.retry_wait_min,
                max=self.retry_wait_max,
            ),
            before_sleep=lambda rs: log.warning(
                "Transient error — retrying (attempt %d/%d): %s",
                rs.attempt_number,
                self.max_retries,
                rs.outcome.exception(),
            ),
            reraise=True,
        )
        def _execute() -> pd.DataFrame:
            conn = self.get_conn()
            try:
                cursor = conn.cursor()
                if parameters:
                    cursor.execute(sql, parameters)
                else:
                    cursor.execute(sql)

                columns = [desc[0] for desc in cursor.description]
                data = cursor.fetchall()
                return pd.DataFrame(data, columns=columns)
            finally:
                cursor.close()
                conn.close()

        df = _execute()
        log.info("get_dataframe: returned %d rows, %d columns", len(df), len(df.columns))
        return df

    def execute_many(
        self,
        sql_list: list[str],
        stop_on_error: bool = True,
    ) -> list[dict[str, Any]]:
        """
        Executes a list of SQL statements in a single connection.

        Useful for running multiple DDL/DML statements that should share a session
        (e.g., SET session variables, then run queries).

        :param sql_list: List of SQL strings to execute in order
        :param stop_on_error: If True (default), rolls back and raises on the first error.
                              If False, continues and returns a report of all errors.
        :returns: List of result dicts with keys: sql_index, sql_preview, status, error
        """
        if not sql_list:
            log.warning("execute_many called with empty sql_list — nothing to do")
            return []

        log.info("execute_many: running %d SQL statements", len(sql_list))

        results: list[dict[str, Any]] = []
        conn = self.get_conn()

        try:
            cursor = conn.cursor()
            for i, sql in enumerate(sql_list):
                sql_preview = sql.strip()[:120].replace("\n", " ")
                log.debug("execute_many [%d/%d]: %s", i + 1, len(sql_list), sql_preview)

                try:
                    cursor.execute(sql)
                    rowcount = cursor.rowcount
                    results.append({
                        "sql_index": i,
                        "sql_preview": sql_preview,
                        "status": "success",
                        "rowcount": rowcount,
                        "error": None,
                    })
                    log.info(
                        "execute_many [%d/%d] ✅ success (rowcount=%s)",
                        i + 1,
                        len(sql_list),
                        rowcount,
                    )

                except Exception as exc:
                    error_msg = str(exc)
                    log.error(
                        "execute_many [%d/%d] ❌ failed: %s",
                        i + 1,
                        len(sql_list),
                        error_msg,
                    )
                    results.append({
                        "sql_index": i,
                        "sql_preview": sql_preview,
                        "status": "failed",
                        "rowcount": None,
                        "error": error_msg,
                    })

                    if stop_on_error:
                        conn.rollback()
                        raise

            conn.commit()

        except Exception:
            conn.rollback()
            raise
        finally:
            cursor.close()
            conn.close()

        failed = [r for r in results if r["status"] == "failed"]
        log.info(
            "execute_many complete: %d succeeded, %d failed",
            len(results) - len(failed),
            len(failed),
        )
        return results

    def test_connection(self) -> tuple[bool, str]:
        """
        Tests the Snowflake connection by running SELECT CURRENT_VERSION().
        Returns (True, version_string) on success, (False, error_message) on failure.
        """
        try:
            df = self.get_dataframe("SELECT CURRENT_VERSION() AS version")
            version = df["VERSION"].iloc[0] if not df.empty else "unknown"
            return True, f"Snowflake {version}"
        except Exception as exc:
            return False, str(exc)
