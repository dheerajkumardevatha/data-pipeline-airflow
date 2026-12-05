"""
Slack Alerting Utilities
========================
Provides callback functions and helpers for sending Airflow pipeline notifications
to Slack via Incoming Webhooks.

Functions:
  - dag_failure_alert(context)         — on_failure_callback for any task
  - data_quality_alert(check, details) — targeted DQ failure notification
  - success_summary(dag_id, metrics)   — daily pipeline success summary

Configuration:
  Slack webhook URL is read from the Airflow connection ``slack_default``
  (password field = webhook path, e.g. /services/T.../B.../xxx).
  Fallback: SLACK_WEBHOOK_URL environment variable.
"""

from __future__ import annotations

import json
import logging
import os
from datetime import datetime
from typing import Any

log = logging.getLogger(__name__)


def _get_webhook_url() -> str | None:
    """
    Resolves the Slack webhook URL from:
    1. Airflow connection ``slack_default`` (preferred — secrets managed by Airflow)
    2. Environment variable ``SLACK_WEBHOOK_URL`` (fallback for local testing)
    """
    try:
        from airflow.hooks.base import BaseHook

        conn = BaseHook.get_connection("slack_default")
        if conn.password:
            # password holds the full webhook URL or just the path
            if conn.password.startswith("http"):
                return conn.password
            return f"https://hooks.slack.com{conn.password}"
    except Exception:
        pass  # connection not configured — fall through to env var

    return os.getenv("SLACK_WEBHOOK_URL")


def _post_to_slack(payload: dict) -> bool:
    """
    POSTs a JSON payload to the Slack webhook.

    Returns True on success, False if webhook is not configured or the POST fails.
    Errors are logged but never raised — alerts should not break pipelines.
    """
    import urllib.request

    url = _get_webhook_url()
    if not url:
        log.warning("Slack webhook not configured — alert not sent")
        return False

    try:
        body = json.dumps(payload).encode("utf-8")
        req = urllib.request.Request(
            url=url,
            data=body,
            headers={"Content-Type": "application/json"},
            method="POST",
        )
        with urllib.request.urlopen(req, timeout=10) as response:
            status = response.status
            if status != 200:
                log.warning("Slack returned HTTP %d — alert may not have been delivered", status)
                return False
        return True
    except Exception as exc:
        log.error("Failed to send Slack alert: %s", exc)
        return False


# ---------------------------------------------------------------------------
# Public API
# ---------------------------------------------------------------------------

def dag_failure_alert(context: dict) -> None:
    """
    Formats and sends a failure notification for a failed Airflow task.

    Attach to any DAG or task as ``on_failure_callback=dag_failure_alert``.

    Args:
        context: Airflow task instance context dict (provided by Airflow automatically).
    """
    dag_id: str = context.get("dag").dag_id if context.get("dag") else "unknown_dag"
    task_id: str = context.get("task_instance").task_id if context.get("task_instance") else "unknown_task"
    execution_date = context.get("execution_date") or context.get("ds", "unknown")
    exception = context.get("exception", "No exception details available")
    log_url: str = context.get("task_instance").log_url if context.get("task_instance") else ""

    timestamp = datetime.utcnow().strftime("%Y-%m-%d %H:%M:%S UTC")

    payload = {
        "attachments": [
            {
                "color": "#ff0000",
                "blocks": [
                    {
                        "type": "header",
                        "text": {
                            "type": "plain_text",
                            "text": f"❌ Airflow Task Failed",
                        },
                    },
                    {
                        "type": "section",
                        "fields": [
                            {"type": "mrkdwn", "text": f"*DAG:*\n`{dag_id}`"},
                            {"type": "mrkdwn", "text": f"*Task:*\n`{task_id}`"},
                            {"type": "mrkdwn", "text": f"*Execution Date:*\n{execution_date}"},
                            {"type": "mrkdwn", "text": f"*Timestamp:*\n{timestamp}"},
                        ],
                    },
                    {
                        "type": "section",
                        "text": {
                            "type": "mrkdwn",
                            "text": f"*Error:*\n```{str(exception)[:500]}```",
                        },
                    },
                    {
                        "type": "actions",
                        "elements": [
                            {
                                "type": "button",
                                "text": {"type": "plain_text", "text": "View Logs"},
                                "url": log_url,
                                "style": "danger",
                            }
                        ],
                    } if log_url else {
                        "type": "section",
                        "text": {"type": "mrkdwn", "text": "_No log URL available_"},
                    },
                ],
            }
        ]
    }

    log.info("Sending failure alert for %s.%s to Slack", dag_id, task_id)
    _post_to_slack(payload)


def data_quality_alert(check_name: str, details: dict[str, Any]) -> None:
    """
    Sends a targeted data quality failure notification.

    Args:
        check_name: Human-readable name of the failed check (e.g. "Row Count: PLAYER_TRANSACTIONS").
        details: Dict of additional context to include in the message.
                 Values should be JSON-serialisable.
    """
    timestamp = datetime.utcnow().strftime("%Y-%m-%d %H:%M:%S UTC")

    # Format details as a markdown list
    detail_lines = "\n".join(f"• *{k}:* `{v}`" for k, v in details.items())

    payload = {
        "attachments": [
            {
                "color": "#ff9800",
                "blocks": [
                    {
                        "type": "header",
                        "text": {
                            "type": "plain_text",
                            "text": "⚠️ Data Quality Alert",
                        },
                    },
                    {
                        "type": "section",
                        "fields": [
                            {"type": "mrkdwn", "text": f"*Check:*\n{check_name}"},
                            {"type": "mrkdwn", "text": f"*Time:*\n{timestamp}"},
                        ],
                    },
                    {
                        "type": "section",
                        "text": {
                            "type": "mrkdwn",
                            "text": f"*Details:*\n{detail_lines}" if detail_lines else "_No details provided_",
                        },
                    },
                ],
            }
        ]
    }

    log.info("Sending data quality alert for '%s'", check_name)
    _post_to_slack(payload)


def success_summary(dag_id: str, metrics: dict[str, Any]) -> None:
    """
    Sends a daily pipeline success summary with key metrics.

    Args:
        dag_id: The DAG that completed successfully.
        metrics: Dict of metric name → value to include in the summary.
                 Use human-readable keys (spaces OK).
    """
    timestamp = datetime.utcnow().strftime("%Y-%m-%d %H:%M:%S UTC")

    metric_fields = []
    for key, value in metrics.items():
        # Format numbers with commas, truncate lists
        if isinstance(value, float):
            formatted = f"{value:,.2f}"
        elif isinstance(value, int):
            formatted = f"{value:,}"
        elif isinstance(value, list):
            formatted = ", ".join(str(v) for v in value[:10])
            if len(value) > 10:
                formatted += f" … (+{len(value) - 10} more)"
        else:
            formatted = str(value)

        metric_fields.append({"type": "mrkdwn", "text": f"*{key}:*\n{formatted}"})

    # Slack blocks fields must come in pairs
    if len(metric_fields) % 2 != 0:
        metric_fields.append({"type": "mrkdwn", "text": "\u200b"})  # zero-width space filler

    payload = {
        "attachments": [
            {
                "color": "#36a64f",
                "blocks": [
                    {
                        "type": "header",
                        "text": {
                            "type": "plain_text",
                            "text": f"✅ {dag_id} — Daily Summary",
                        },
                    },
                    {
                        "type": "section",
                        "fields": metric_fields,
                    },
                    {
                        "type": "context",
                        "elements": [
                            {"type": "mrkdwn", "text": f"Completed at {timestamp}"}
                        ],
                    },
                ],
            }
        ]
    }

    log.info("Sending success summary for %s", dag_id)
    _post_to_slack(payload)
