"""Incident notifications, attached to every DAG task via on_failure_callback.

Routing by severity:
* DQ gate failure (dq_* task) -> **ServiceNow incident** (critical): bad data must
  never reach gold, so it raises a tracked, on-call-visible ticket. Also posts a
  heads-up to the Teams channel.
* Any other failure (a job raises, sensor times out) -> **MS Teams** (warning),
  after Airflow retries are exhausted — transient issues self-heal.

Everything is env-guarded: with nothing configured (local runs, tests) it degrades
to a log line, so the alerting path itself can never cascade a failure.
"""
import base64
import json
import os
import urllib.request


def notify_failure(context):
    """Airflow on_failure_callback."""
    ti = context.get("task_instance")
    emit(
        dag_id=getattr(ti, "dag_id", "unknown"),
        task_id=getattr(ti, "task_id", "unknown"),
        exec_date=context.get("logical_date") or context.get("execution_date"),
        log_url=getattr(ti, "log_url", ""),
    )


def emit(dag_id, task_id, exec_date="local", log_url=""):
    """Direct entrypoint so non-Airflow runners (run_local.py) share the routing."""
    is_dq = task_id.startswith("dq_")
    severity = "critical" if is_dq else "warning"
    kind = "DATA QUALITY breach" if is_dq else "task failure"
    text = (f"[{severity.upper()}] {kind} in {dag_id}\n"
            f"task: {task_id}  run: {exec_date}\n{log_url}")

    teams_url = os.environ.get("TEAMS_WEBHOOK_URL")
    snow = _servicenow_config()

    routed = False
    try:
        if is_dq and snow:
            _create_servicenow_incident(snow, dag_id, task_id, exec_date, log_url)
            routed = True
        if teams_url:
            _post_teams(teams_url, text, severity)
            routed = True
    except Exception as exc:  # never let the alerter crash the callback
        print(f"[alerts] delivery failed: {exc}")

    if not routed:
        print(f"[alerts] (no channel configured) would raise/notify:\n{text}")


def _servicenow_config():
    """Return (instance, user, password) if all are set, else None."""
    instance = os.environ.get("SERVICENOW_INSTANCE")
    user = os.environ.get("SERVICENOW_USER")
    password = os.environ.get("SERVICENOW_PASSWORD")
    return (instance, user, password) if all((instance, user, password)) else None


def _create_servicenow_incident(snow, dag_id, task_id, exec_date, log_url):
    """Open a ServiceNow incident via the Table API (urgency/impact 1 = critical)."""
    instance, user, password = snow
    url = f"https://{instance}.service-now.com/api/now/table/incident"
    body = {
        "short_description": f"DQ breach in {dag_id}.{task_id} (run {exec_date})",
        "description": f"Data quality gate failed.\ntask: {task_id}\nrun: {exec_date}\nlog: {log_url}",
        "urgency": "1",
        "impact": "1",
        "category": "data_quality",
    }
    token = base64.b64encode(f"{user}:{password}".encode()).decode()
    _post(url, body, headers={"Authorization": f"Basic {token}", "Accept": "application/json"})


def _post_teams(url, text, severity):
    """Post an MS Teams MessageCard; red for critical, amber for warning."""
    card = {
        "@type": "MessageCard",
        "@context": "http://schema.org/extensions",
        "themeColor": "D63333" if severity == "critical" else "FFA500",
        "summary": f"{severity} pipeline alert",
        "text": text,
    }
    _post(url, card)


def _post(url: str, payload: dict, headers: dict | None = None):
    all_headers = {"Content-Type": "application/json", **(headers or {})}
    req = urllib.request.Request(url, data=json.dumps(payload).encode(), headers=all_headers)
    urllib.request.urlopen(req, timeout=10)
