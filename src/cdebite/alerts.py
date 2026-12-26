"""Send a short alert when an Airflow task fails for the last time."""

import os

import boto3
from botocore.exceptions import BotoCoreError, ClientError

from cdebite.postgres_source import safe_reason


def failure_message(context) -> tuple[str, str]:
    """Name the failed task and run only. Error text can quote source rows."""
    ti = context["ti"]
    subject = f"CDEBite task failed: {ti.dag_id}.{ti.task_id}"[:100]
    body = "\n".join(
        [
            f"DAG: {ti.dag_id}",
            f"Task: {ti.task_id}",
            f"Run: {ti.run_id}",
            f"Attempt: {ti.try_number}",
            "Open the task log in Airflow for the cause.",
        ]
    )
    return subject, body


def notify_failure(context, sns=None) -> None:
    topic = os.environ.get("CDEBITE_ALERT_TOPIC_ARN")
    if not topic:
        print("Alert not sent: CDEBITE_ALERT_TOPIC_ARN is not set")
        return
    subject, body = failure_message(context)
    try:
        (sns or boto3.client("sns")).publish(
            TopicArn=topic, Subject=subject, Message=body
        )
    except (BotoCoreError, ClientError) as error:
        print(f"Alert not sent: {safe_reason(error)}")
