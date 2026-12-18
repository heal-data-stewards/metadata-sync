"""The studies board Lambda end to end, with MySQL, S3, monday.com and Slack all faked."""

import json
import sys
from pathlib import Path

import pandas as pd
import pytest

pytest.importorskip("boto3")
pytest.importorskip("mysql.connector")
pytest.importorskip("xlsxwriter")

from test_monday_sync import BoardClient, item  # noqa: E402

LAMBDA_DIR = Path(__file__).resolve().parent.parent / "monday_studies_board_lambda"

# Lambda folders are flat, so several of them have a db.py, notify.py and so on.
# Import this one's copies for the length of these tests only, so they do not
# shadow another Lambda's modules in tests that run in the same session.
_FLAT_MODULES = ("lambda_function", "db", "notify", "column_mapping", "sources")


@pytest.fixture(scope="module")
def lam():
    saved = {name: sys.modules.pop(name) for name in _FLAT_MODULES if name in sys.modules}
    sys.path.insert(0, str(LAMBDA_DIR))
    try:
        import lambda_function
        yield lambda_function
    finally:
        sys.path.remove(str(LAMBDA_DIR))
        for name in _FLAT_MODULES:
            sys.modules.pop(name, None)
        sys.modules.update(saved)


class FakeS3:
    def __init__(self):
        self.puts = {}

    def put_object(self, Bucket, Key, Body):
        self.puts[Key] = Body


class Context:
    def __init__(self, ms):
        self.ms = ms

    def get_remaining_time_in_millis(self):
        return self.ms


@pytest.fixture
def setup(lam, monkeypatch):
    s3, client, slack = FakeS3(), BoardClient([item("10", "HDP1", c_year="2023", c_fund="100"), item("11", "GONE")]), []

    class Conn:
        def close(self):
            pass

    summary = pd.DataFrame({
        "key": ["HDP1", "HDP2"], "Total Funded": ["250", None], "Award Year": ["2023", "2023"],
        "study_most_recent_appl": ["5", "6"], "Contact Email": [None, None],   # renamed by prepare_for_export
    })
    monkeypatch.setattr(lam, "connect_mysql", lambda: Conn())
    monkeypatch.setattr(lam, "read_study_summary", lambda conn: summary.copy())
    monkeypatch.setattr(lam.boto3, "client", lambda name: s3)
    monkeypatch.setattr(lam, "MondayClient", lambda: client)
    monkeypatch.setattr(lam, "notify_slack", slack.append)
    monkeypatch.setenv("MONDAY_BOARD_ID", "5")
    monkeypatch.setenv("MAX_MOVE_FRACTION", "1")
    for name in ("APPLY", "ALLOW_PRODUCTION_BOARD", "CREATE_MISSING_LABELS", "TIME_MARGIN_SECONDS"):
        monkeypatch.delenv(name, raising=False)
    return s3, client, slack


def test_without_a_board_id_it_only_builds_the_files(lam, setup, monkeypatch):
    s3, client, slack = setup
    monkeypatch.delenv("MONDAY_BOARD_ID")
    out = lam.lambda_handler({}, Context(900_000))
    body = json.loads(out["body"])
    assert out["statusCode"] == 200 and "sync" not in body
    assert client.calls == [] and not any("sync_reports" in k for k in s3.puts)


def test_default_is_a_dry_run(lam, setup):
    s3, client, slack = setup
    out = lam.lambda_handler({}, Context(900_000))
    assert out["statusCode"] == 200 and client.calls == []
    assert "dry run" in slack[0] and "To update: 1 studies" in slack[0]
    assert any(k.endswith("changes_long.csv") for k in s3.puts)


def test_apply_writes_and_reports(lam, setup, monkeypatch):
    s3, client, slack = setup
    monkeypatch.setenv("APPLY", "true")
    out = lam.lambda_handler({}, Context(900_000))
    body = json.loads(out["body"])
    assert out["statusCode"] == 200 and body["sync"]["applied"] and body["sync"]["failed"] == 0
    assert [c[0] for c in client.calls] == ["group", "group", "create", "move", "update"]
    assert "Updated: 1 studies" in slack[0] and "Added: 1 new studies" in slack[0]
    assert any(k.endswith("apply_log.csv") for k in s3.puts)


def test_an_event_can_force_a_dry_run_but_never_force_a_write(lam, setup, monkeypatch):
    s3, client, slack = setup
    monkeypatch.setenv("APPLY", "true")
    lam.lambda_handler({"apply": False}, Context(900_000))
    assert client.calls == []
    monkeypatch.delenv("APPLY")
    lam.lambda_handler({"apply": True}, Context(900_000))
    assert client.calls == []


def test_it_stops_before_the_lambda_timeout(lam, setup, monkeypatch):
    s3, client, slack = setup
    monkeypatch.setenv("APPLY", "true")
    lam.lambda_handler({}, Context(100_000))     # less time left than the 150 s margin
    assert client.calls[-1][0] != "update" and "Ran out of time: 3 writes left" in slack[0]


def test_the_production_board_is_refused_and_reported(lam, setup, monkeypatch):
    s3, client, slack = setup
    monkeypatch.setenv("APPLY", "true")
    monkeypatch.setenv("MONDAY_BOARD_ID", "1953661502")
    out = lam.lambda_handler({}, Context(900_000))
    assert out["statusCode"] == 500 and client.calls == []
    assert "Board sync failed" in slack[0] and "production" in slack[0]
    assert any(k.endswith(".xlsx") for k in s3.puts)     # the files were still built
