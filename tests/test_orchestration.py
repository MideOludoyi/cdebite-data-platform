"""Check window planning, the dbt login and failure alerts without AWS access."""

import json
from datetime import UTC, datetime
from types import SimpleNamespace

import pytest
from botocore.exceptions import ClientError

from cdebite.alerts import failure_message, notify_failure
from cdebite.run_dbt import dbt_environment
from cdebite.schedule import plan_window

DAY_START = datetime(2026, 10, 15, tzinfo=UTC)
DAY_END = datetime(2026, 10, 16, tzinfo=UTC)


def test_scheduled_window_reaches_back_one_day():
    window = plan_window(None, None, DAY_START, DAY_END)

    assert window == {"start": "2026-10-14T00:00:00Z", "end": "2026-10-16T00:00:00Z"}


def test_requested_window_overrides_the_interval():
    window = plan_window(
        "2026-10-01T00:00:00Z", "2026-11-02T00:00:00+00:00", None, None
    )

    assert window == {"start": "2026-10-01T00:00:00Z", "end": "2026-11-02T00:00:00Z"}


@pytest.mark.parametrize(
    ("start", "end", "message"),
    [
        ("2026-10-01T00:00:00Z", None, "both"),
        ("2026-10-01T00:00:00+01:00", "2026-10-02T00:00:00Z", "UTC"),
        ("2026-10-02T00:00:00Z", "2026-10-01T00:00:00Z", "after"),
        (None, None, "data interval"),
    ],
)
def test_unclear_windows_are_refused(start, end, message):
    with pytest.raises(ValueError, match=message):
        plan_window(start, end, None, None)


class FakeSecrets:
    def get_secret_value(self, SecretId):
        assert SecretId == "arn:test:secret"
        return {"SecretString": json.dumps({"username": "u", "password": "p"})}


def test_dbt_login_is_added_to_a_copy_of_the_environment():
    base = {"DBT_REDSHIFT_HOST": "warehouse.test"}

    env = dbt_environment(FakeSecrets(), "arn:test:secret", base)

    assert env == {
        "DBT_REDSHIFT_HOST": "warehouse.test",
        "DBT_REDSHIFT_USER": "u",
        "DBT_REDSHIFT_PASSWORD": "p",
    }
    assert "DBT_REDSHIFT_PASSWORD" not in base


CONTEXT = {
    "ti": SimpleNamespace(
        dag_id="cdebite_orders",
        task_id="load_orders",
        run_id="manual__2026-12-26",
        try_number=3,
    )
}


class FakeSNS:
    def __init__(self, error=None):
        self.error = error
        self.sent = []

    def publish(self, **message):
        if self.error:
            raise self.error
        self.sent.append(message)


def test_failure_alert_names_the_task_and_run_only():
    subject, body = failure_message(CONTEXT)

    assert subject == "CDEBite task failed: cdebite_orders.load_orders"
    assert "Run: manual__2026-12-26" in body
    assert "Attempt: 3" in body


def test_failure_alert_is_published_to_the_topic(monkeypatch):
    monkeypatch.setenv("CDEBITE_ALERT_TOPIC_ARN", "arn:test:topic")
    sns = FakeSNS()

    notify_failure(CONTEXT, sns=sns)

    assert [message["TopicArn"] for message in sns.sent] == ["arn:test:topic"]


def test_a_failed_alert_does_not_raise(monkeypatch, capsys):
    monkeypatch.setenv("CDEBITE_ALERT_TOPIC_ARN", "arn:test:topic")
    denied = ClientError({"Error": {"Code": "AuthorizationError"}}, "Publish")

    notify_failure(CONTEXT, sns=FakeSNS(error=denied))

    assert "Alert not sent: AuthorizationError" in capsys.readouterr().out
