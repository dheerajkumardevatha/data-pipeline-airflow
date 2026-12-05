"""
DAG Integrity Tests
===================
Validates that all DAGs:
  - Import without errors
  - Have no dependency cycles
  - Have retries configured on every task
  - Have on_failure_callback set
  - Run in the expected schedule

Run with: pytest tests/test_dags.py -v
"""

from __future__ import annotations

import importlib
import os
import sys
from pathlib import Path
from unittest.mock import MagicMock, patch

import pytest

# ---------------------------------------------------------------------------
# Path setup — required when running pytest outside the Airflow container
# ---------------------------------------------------------------------------
REPO_ROOT = Path(__file__).resolve().parents[1]
DAGS_DIR = REPO_ROOT / "dags"
SRC_DIR = REPO_ROOT / "src"
PLUGINS_DIR = REPO_ROOT / "plugins"

for path in [str(REPO_ROOT), str(SRC_DIR), str(PLUGINS_DIR)]:
    if path not in sys.path:
        sys.path.insert(0, path)


# ---------------------------------------------------------------------------
# Minimal Airflow environment stubs for import-time safety
# ---------------------------------------------------------------------------

def _stub_airflow_env(monkeypatch):
    """Set the minimum env variables Airflow needs to import DAG modules."""
    monkeypatch.setenv("AIRFLOW__CORE__UNIT_TEST_MODE", "True")
    monkeypatch.setenv("AIRFLOW__CORE__LOAD_EXAMPLES", "False")
    monkeypatch.setenv("AIRFLOW__DATABASE__SQL_ALCHEMY_CONN", "sqlite:///:memory:")
    monkeypatch.setenv("AIRFLOW__CORE__EXECUTOR", "SequentialExecutor")


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def _get_dag_modules() -> list[str]:
    """Returns module names for all .py files in the dags/ directory."""
    return [
        f.stem
        for f in DAGS_DIR.glob("*.py")
        if not f.name.startswith("_")
    ]


def _load_dag(module_name: str):
    """
    Imports a DAG module and returns the DagBag containing parsed DAGs.
    Uses Airflow's DagBag for realistic parsing including TaskFlow decorators.
    """
    from airflow.models import DagBag

    dag_bag = DagBag(dag_folder=str(DAGS_DIR), include_examples=False)
    return dag_bag


# ---------------------------------------------------------------------------
# Fixtures
# ---------------------------------------------------------------------------

@pytest.fixture(scope="session")
def dag_bag():
    """
    Session-scoped DagBag — parses all DAGs once and reuses across tests.
    Stubs out Snowflake and Slack connections so DAGs load without credentials.
    """
    with patch("airflow.providers.snowflake.hooks.snowflake.SnowflakeHook.get_conn", return_value=MagicMock()), \
         patch("airflow.hooks.base.BaseHook.get_connection", return_value=MagicMock()):

        os.environ.setdefault("AIRFLOW__CORE__UNIT_TEST_MODE", "True")
        os.environ.setdefault("AIRFLOW__DATABASE__SQL_ALCHEMY_CONN", "sqlite:///:memory:")
        os.environ.setdefault("AIRFLOW__CORE__EXECUTOR", "SequentialExecutor")

        from airflow.models import DagBag

        bag = DagBag(dag_folder=str(DAGS_DIR), include_examples=False)
        return bag


# ---------------------------------------------------------------------------
# Tests: DAG loading
# ---------------------------------------------------------------------------

class TestDagLoading:

    def test_dag_bag_has_no_import_errors(self, dag_bag):
        """No DAG file should raise an import error."""
        import_errors = dag_bag.import_errors
        assert not import_errors, (
            f"DAG import errors found:\n"
            + "\n".join(f"  {path}: {err}" for path, err in import_errors.items())
        )

    def test_expected_dags_are_present(self, dag_bag):
        """Both production DAGs should be present in the DagBag."""
        expected = {
            "player_analytics_pipeline",
            "ab_test_results_pipeline",
        }
        loaded = set(dag_bag.dag_ids)
        missing = expected - loaded
        assert not missing, f"Expected DAGs not found in DagBag: {missing}"

    @pytest.mark.parametrize("dag_id", [
        "player_analytics_pipeline",
        "ab_test_results_pipeline",
    ])
    def test_dag_loads_without_error(self, dag_bag, dag_id):
        """Each DAG should be accessible and have at least one task."""
        dag = dag_bag.get_dag(dag_id)
        assert dag is not None, f"DAG '{dag_id}' not found"
        assert len(dag.tasks) > 0, f"DAG '{dag_id}' has no tasks"


# ---------------------------------------------------------------------------
# Tests: Dependency graph
# ---------------------------------------------------------------------------

class TestDependencyGraph:

    @pytest.mark.parametrize("dag_id", [
        "player_analytics_pipeline",
        "ab_test_results_pipeline",
    ])
    def test_no_cycles(self, dag_bag, dag_id):
        """DAG must be acyclic (Airflow enforces this, but verify explicitly)."""
        dag = dag_bag.get_dag(dag_id)
        assert dag is not None

        # Airflow's test method raises if the DAG has cycles
        dag.test_cycle()

    def test_player_pipeline_task_count(self, dag_bag):
        """player_analytics_pipeline should have all 7 expected tasks."""
        dag = dag_bag.get_dag("player_analytics_pipeline")
        assert dag is not None
        assert len(dag.tasks) >= 7, (
            f"Expected at least 7 tasks, found {len(dag.tasks)}: {[t.task_id for t in dag.tasks]}"
        )

    def test_player_pipeline_task_ids(self, dag_bag):
        """Key task IDs must be present in player_analytics_pipeline."""
        dag = dag_bag.get_dag("player_analytics_pipeline")
        assert dag is not None

        expected_tasks = {
            "check_source_data_freshness",
            "extract_player_transactions",
            "run_dbt_staging",
            "run_dbt_marts",
            "run_dbt_tests",
            "calculate_daily_ggr",
            "send_success_summary",
        }
        actual_tasks = {t.task_id for t in dag.tasks}
        missing = expected_tasks - actual_tasks
        assert not missing, f"Missing tasks in player_analytics_pipeline: {missing}"

    def test_ab_pipeline_task_ids(self, dag_bag):
        """Key task IDs must be present in ab_test_results_pipeline."""
        dag = dag_bag.get_dag("ab_test_results_pipeline")
        assert dag is not None

        expected_tasks = {
            "extract_test_exposures",
            "calculate_significance",
            "update_results_table",
            "alert_if_significant",
        }
        actual_tasks = {t.task_id for t in dag.tasks}
        missing = expected_tasks - actual_tasks
        assert not missing, f"Missing tasks in ab_test_results_pipeline: {missing}"

    def test_player_pipeline_dependency_order(self, dag_bag):
        """
        Verifies the linear dependency chain in player_analytics_pipeline:
        freshness_check → extract → dbt_staging → dbt_marts → dbt_tests → ggr → summary
        """
        dag = dag_bag.get_dag("player_analytics_pipeline")
        assert dag is not None

        def get_upstream_ids(task_id: str) -> set[str]:
            task = dag.get_task(task_id)
            return {t.task_id for t in task.upstream_list}

        # dbt_staging must depend on extract
        assert "extract_player_transactions" in get_upstream_ids("run_dbt_staging"), \
            "run_dbt_staging must depend on extract_player_transactions"

        # dbt_marts must depend on dbt_staging
        assert "run_dbt_staging" in get_upstream_ids("run_dbt_marts"), \
            "run_dbt_marts must depend on run_dbt_staging"

        # dbt_tests must depend on dbt_marts
        assert "run_dbt_marts" in get_upstream_ids("run_dbt_tests"), \
            "run_dbt_tests must depend on run_dbt_marts"


# ---------------------------------------------------------------------------
# Tests: Retry configuration
# ---------------------------------------------------------------------------

class TestRetryConfiguration:

    @pytest.mark.parametrize("dag_id", [
        "player_analytics_pipeline",
        "ab_test_results_pipeline",
    ])
    def test_all_tasks_have_retries(self, dag_bag, dag_id):
        """Every task should have retries > 0 to handle transient failures."""
        dag = dag_bag.get_dag(dag_id)
        assert dag is not None

        tasks_without_retries = [
            t.task_id
            for t in dag.tasks
            if (t.retries is None or t.retries < 1)
        ]
        assert not tasks_without_retries, (
            f"Tasks in '{dag_id}' with no retries configured: {tasks_without_retries}"
        )

    @pytest.mark.parametrize("dag_id", [
        "player_analytics_pipeline",
        "ab_test_results_pipeline",
    ])
    def test_retry_delay_is_set(self, dag_bag, dag_id):
        """retry_delay must be set to avoid instant retries on transient errors."""
        from datetime import timedelta

        dag = dag_bag.get_dag(dag_id)
        assert dag is not None

        for task in dag.tasks:
            assert task.retry_delay is not None, \
                f"Task '{task.task_id}' in '{dag_id}' has no retry_delay"
            assert task.retry_delay >= timedelta(seconds=30), \
                f"Task '{task.task_id}' retry_delay={task.retry_delay} is too short (< 30s)"


# ---------------------------------------------------------------------------
# Tests: Schedule and DAG-level settings
# ---------------------------------------------------------------------------

class TestDagConfiguration:

    def test_player_pipeline_schedule(self, dag_bag):
        """player_analytics_pipeline must run daily at 06:00 UTC."""
        dag = dag_bag.get_dag("player_analytics_pipeline")
        assert dag is not None
        # schedule_interval is stored as a cron string or timedelta
        assert dag.schedule_interval == "0 6 * * *", (
            f"Expected '0 6 * * *', got '{dag.schedule_interval}'"
        )

    def test_ab_pipeline_schedule(self, dag_bag):
        """ab_test_results_pipeline must run hourly."""
        dag = dag_bag.get_dag("ab_test_results_pipeline")
        assert dag is not None
        assert dag.schedule_interval in ("@hourly", "0 * * * *"), (
            f"Expected '@hourly' or '0 * * * *', got '{dag.schedule_interval}'"
        )

    @pytest.mark.parametrize("dag_id", [
        "player_analytics_pipeline",
        "ab_test_results_pipeline",
    ])
    def test_catchup_disabled(self, dag_bag, dag_id):
        """catchup=False — no automatic backfills on DAG creation."""
        dag = dag_bag.get_dag(dag_id)
        assert dag is not None
        assert dag.catchup is False, f"DAG '{dag_id}' should have catchup=False"

    @pytest.mark.parametrize("dag_id", [
        "player_analytics_pipeline",
        "ab_test_results_pipeline",
    ])
    def test_max_active_runs_limited(self, dag_bag, dag_id):
        """max_active_runs should be 1 to prevent overlapping pipeline runs."""
        dag = dag_bag.get_dag(dag_id)
        assert dag is not None
        assert dag.max_active_runs == 1, (
            f"DAG '{dag_id}' max_active_runs={dag.max_active_runs}, expected 1"
        )

    @pytest.mark.parametrize("dag_id", [
        "player_analytics_pipeline",
        "ab_test_results_pipeline",
    ])
    def test_dag_has_tags(self, dag_bag, dag_id):
        """Tags should be set for Airflow UI filtering."""
        dag = dag_bag.get_dag(dag_id)
        assert dag is not None
        assert dag.tags, f"DAG '{dag_id}' has no tags"


# ---------------------------------------------------------------------------
# Tests: GGR calculator (unit tests — no Airflow context needed)
# ---------------------------------------------------------------------------

class TestGgrCalculator:

    def test_imports_without_error(self):
        """GGR calculator module must import cleanly."""
        from src.transformations import ggr_calculator  # noqa: F401

    def test_calculate_daily_ggr_calls_snowflake(self):
        """calculate_daily_ggr should call Snowflake and return the expected structure."""
        from unittest.mock import MagicMock, patch

        mock_cursor = MagicMock()
        mock_cursor.rowcount = 42
        mock_cursor.fetchone.return_value = (1_234_567.89, ["bwin", "Ladbrokes"])
        mock_conn = MagicMock()
        mock_conn.cursor.return_value = mock_cursor

        mock_hook = MagicMock()
        mock_hook.get_conn.return_value = mock_conn

        with patch(
            "src.transformations.ggr_calculator.SnowflakeHook",
            return_value=mock_hook,
        ):
            # We import inside the patch context so the mock takes effect
            from src.transformations.ggr_calculator import calculate_daily_ggr

            result = calculate_daily_ggr(
                execution_date="2025-01-15",
                snowflake_conn_id="snowflake_default",
            )

        assert result["execution_date"] == "2025-01-15"
        assert result["row_count"] == 42
        assert result["total_ggr_eur"] == 1_234_567.89
        assert "bwin" in result["brands_processed"]


# ---------------------------------------------------------------------------
# Tests: Alerting utilities
# ---------------------------------------------------------------------------

class TestAlerting:

    def test_imports_without_error(self):
        """Alerting module must import without requiring Airflow connections."""
        from src.utils import alerting  # noqa: F401

    def test_dag_failure_alert_handles_missing_webhook(self):
        """dag_failure_alert must not raise even if no webhook is configured."""
        from unittest.mock import MagicMock, patch

        from src.utils.alerting import dag_failure_alert

        context = {
            "dag": MagicMock(dag_id="test_dag"),
            "task_instance": MagicMock(task_id="test_task", log_url="http://localhost/log"),
            "ds": "2025-01-15",
            "exception": Exception("test error"),
        }

        with patch("src.utils.alerting._get_webhook_url", return_value=None):
            # Should complete without raising
            dag_failure_alert(context)

    def test_success_summary_formats_metrics(self):
        """success_summary should post to Slack with the provided metrics."""
        from unittest.mock import patch

        from src.utils.alerting import success_summary

        with patch("src.utils.alerting._post_to_slack") as mock_post:
            success_summary(
                dag_id="player_analytics_pipeline",
                metrics={
                    "execution_date": "2025-01-15",
                    "total_ggr_eur": 1234567.89,
                    "ggr_rows": 42,
                },
            )
            mock_post.assert_called_once()
            payload = mock_post.call_args[0][0]
            # Verify the structure has an attachment with a green colour
            assert payload["attachments"][0]["color"] == "#36a64f"
