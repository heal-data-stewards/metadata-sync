"""Offline tests for monday_api and the studies sync -- no monday.com access needed."""

import sys
from pathlib import Path

import pandas as pd
import pytest
import requests

ROOT = Path(__file__).resolve().parent.parent
sys.path[:0] = [str(ROOT / "monday_studies_board_lambda")]

from monday_api import (  # noqa: E402
    Board, Column, Item, MondayAPIError, MondayClient, MondayDailyLimitError,
    apply_plan, board_to_dataframe, check_plan, plan_sync,
)
import time  # noqa: E402
from decimal import Decimal  # noqa: E402
from datetime import date  # noqa: E402
from monday_api.columns import canonical, encode  # noqa: E402
from studies_sync import (  # noqa: E402
    SyncRefused, backfill_emails, default_config, format_sync_message, needs_a_look, run_board_sync,
)

BOARD = Board(
    id="1",
    name="Test",
    groups={"Studies": "g_main", "Curated": "g_cur"},
    columns=[
        Column("name", "Name", "name"),
        Column("c_appl", "Most Recent Appl_ID", "text"),
        Column("c_mail", "Contact Email", "text"),
        Column("c_year", "Award Year", "status", {"2023": 7, "2024": 8}),
        Column("c_fund", "Total Funded", "numbers"),
        Column("c_end", "Project End date", "date"),
        Column("c_link", "DD Tracker", "board_relation"),
    ],
)


def item(item_id, name, group="Studies", **values):
    return Item(item_id, name, f"id_{group}", group, values)


def new_data(*rows):
    defaults = {"Most Recent Appl_ID": "-", "Contact Email": "-", "Award Year": "2023",
                "Total Funded": "-", "Project End date": ""}
    return pd.DataFrame([{**defaults, **r} for r in rows])


# ---------------------------------------------------------------------------
# Values
# ---------------------------------------------------------------------------

@pytest.mark.parametrize("old, new, kind", [
    ("2012-09-15", "2012-09-15 00:00:00", "date"),
    ("50", "50.0", "numbers"),
    ("0", "0.0", "numbers"),
    ("", "-", "text"),
    ("a\nb", " a\r\nb ", "text"),
])
def test_formatting_differences_are_not_changes(old, new, kind):
    assert canonical(old, kind) == canonical(new, kind)


def test_numbers_keep_integer_zeros():
    assert canonical("100", "numbers") == "100"
    assert canonical("17.30", "numbers") == "17.3"


def test_status_is_written_by_label_id():
    column = BOARD.column_by_title("Award Year")
    assert encode("2024", column) == ({"index": 8}, "2024", None)
    assert encode("2027", column)[2] is not None
    assert encode("2027", column, create_labels=True)[0] == {"label": "2027"}


def test_blank_clears_numbers_with_null_not_zero():
    assert encode("-", BOARD.column_by_title("Total Funded")) == (None, "", None)


def test_invalid_values_are_refused():
    assert encode("R01", BOARD.column_by_title("Total Funded"))[2]
    assert encode("2024-13-40", BOARD.column_by_title("Project End date"))[2]


# ---------------------------------------------------------------------------
# Planning
# ---------------------------------------------------------------------------

def test_plan_splits_updates_creates_and_moves():
    items = [
        item("10", "HDP1", c_year="2023", c_fund="100", c_link="keep"),
        item("11", "GONE"),
    ]
    data = new_data({"key": "HDP1", "Total Funded": "250.0"}, {"key": "HDP2"})
    plan = plan_sync(BOARD, items, data, default_config())

    assert plan.updates[["key", "column", "old_value", "new_value"]].values.tolist() == [
        ["HDP1", "Total Funded", "100", "250"]]
    assert plan.update_values == {"10": {"c_fund": "250"}}
    assert plan.creates[["key", "target_group"]].values.tolist() == [["HDP2", "To be Added"]]
    # new items: placeholder dashes in text columns, no empty numbers/dates
    assert plan.create_values == [("HDP2", {"c_appl": "-", "c_mail": "-", "c_year": {"index": 7}})]
    assert plan.moves[["key", "to_group"]].values.tolist() == [["GONE", "To be Deleted"]]


def test_unchanged_board_gives_an_empty_plan():
    items = [item("10", "HDP1", c_appl="5", c_mail="-", c_year="2023", c_fund="", c_end="2024-01-31")]
    data = new_data({"key": "HDP1", "Most Recent Appl_ID": "5", "Project End date": "2024-01-31 00:00:00"})
    plan = plan_sync(BOARD, items, data, default_config())
    assert plan.updates.empty and plan.creates.empty and plan.moves.empty


def test_protected_and_already_parked_items_are_not_moved():
    items = [item("1", "A", group="Curated"), item("2", "B", group="To be Deleted"), item("3", "HDP1")]
    plan = plan_sync(BOARD, items, new_data({"key": "HDP1"}), default_config(protected_groups=("Curated",)))
    assert plan.moves.empty


def test_duplicate_keys_are_left_alone():
    items = [item("1", "HDP1"), item("2", "HDP1"), item("3", "HDP2")]
    data = new_data({"key": "HDP1", "Total Funded": "5"}, {"key": "HDP2"}, {"key": "HDP2"})
    plan = plan_sync(BOARD, items, data, default_config())
    assert plan.updates.empty and plan.creates.empty and plan.moves.empty
    assert len(plan.skipped) == 2


def test_keep_on_blank():
    items = [item("1", "HDP1", c_year="2023", c_fund="100")]
    plan = plan_sync(BOARD, items, new_data({"key": "HDP1"}), default_config(keep_on_blank=("Total Funded",)))
    assert plan.updates.empty


def test_guard_against_mass_moves_and_empty_data():
    items = [item(str(i), f"K{i}") for i in range(10)]
    plan = plan_sync(BOARD, items, new_data({"key": "K0"}), default_config())
    assert check_plan(plan, max_move_fraction=0.05)
    with pytest.raises(ValueError):
        plan_sync(BOARD, items, new_data({"key": "K0"}).iloc[0:0], default_config())


# ---------------------------------------------------------------------------
# Email backfill
# ---------------------------------------------------------------------------

def test_backfill_matches_appl_id_but_never_a_blank_one():
    board = pd.DataFrame({"Most Recent Appl_ID": ["5", "-", ""], "Contact Email": ["a@x.org", "b@x.org", "c@x.org"]})
    data = new_data({"key": "A", "Most Recent Appl_ID": "5.0"}, {"key": "B"}, {"key": "C", "Most Recent Appl_ID": ""})
    out, filled = backfill_emails(data, board)
    assert out["Contact Email"].tolist() == ["a@x.org", "-", "-"]
    assert filled["key"].tolist() == ["A"]


def test_empty_board_only_creates():
    config = default_config()
    data = new_data({"key": "HDP1", "Most Recent Appl_ID": "5"})
    out, filled = backfill_emails(data, board_to_dataframe(BOARD, [], config))
    plan = plan_sync(BOARD, [], out, config)
    assert filled.empty and len(plan.creates) == 1 and plan.moves.empty


def test_backfill_does_not_override_a_new_email():
    board = pd.DataFrame({"Most Recent Appl_ID": ["5"], "Contact Email": ["old@x.org"]})
    out, filled = backfill_emails(new_data({"key": "A", "Most Recent Appl_ID": "5", "Contact Email": "new@x.org"}), board)
    assert out["Contact Email"].tolist() == ["new@x.org"] and filled.empty


# ---------------------------------------------------------------------------
# Applying
# ---------------------------------------------------------------------------

class FakeClient:
    def __init__(self, fail_on=None):
        self.calls, self.fail_on = [], fail_on

    def _record(self, *call):
        if self.fail_on == call[0]:
            raise MondayAPIError("boom")
        self.calls.append(call)
        return "new_id"

    def create_group(self, board_id, title):
        return self._record("group", title)

    def change_column_values(self, board_id, item_id, values, create_labels):
        return self._record("update", item_id)

    def create_item(self, board_id, name, group_id, values, create_labels):
        return self._record("create", name, group_id)

    def move_item(self, item_id, group_id):
        return self._record("move", item_id)


def sample_plan():
    items = [item("10", "HDP1", c_year="2024"), item("11", "GONE")]
    return plan_sync(BOARD, items, new_data({"key": "HDP1"}, {"key": "HDP2"}), default_config())


def test_apply_creates_missing_groups_then_writes_new_items_first():
    client = FakeClient()
    result = apply_plan(client, BOARD, sample_plan(), default_config())
    assert [c[0] for c in client.calls] == ["group", "group", "create", "move", "update"]
    assert (result.log["status"] == "ok").all() and not result.stopped and result.remaining == 0


def test_apply_carries_on_after_a_failed_write():
    result = apply_plan(FakeClient(fail_on="update"), BOARD, sample_plan(), default_config())
    assert result.log["status"].tolist() == ["ok", "ok", "error"] and result.failed == 1


def test_apply_stops_when_out_of_time_and_says_what_is_left():
    client = FakeClient()
    result = apply_plan(client, BOARD, sample_plan(), default_config(), deadline=time.monotonic() - 1)
    assert [c[0] for c in client.calls] == ["group", "group"]   # groups only, no item writes
    assert result.stopped == "deadline" and result.attempted == 0 and result.remaining == 3


def test_apply_stops_part_way_through():
    ticks = iter([0, 0, 100])   # third write finds the deadline passed
    real = time.monotonic
    time.monotonic = lambda: next(ticks)
    try:
        client = FakeClient()
        result = apply_plan(client, BOARD, sample_plan(), default_config(), deadline=50)
    finally:
        time.monotonic = real
    assert [c[0] for c in client.calls][-2:] == ["create", "move"]
    assert result.stopped == "deadline" and result.attempted == 2 and result.remaining == 1


# ---------------------------------------------------------------------------
# Client retries
# ---------------------------------------------------------------------------

class Response:
    def __init__(self, status, body, headers=None):
        self.status_code, self._body, self.headers = status, body, headers or {}

    def json(self):
        return self._body


class Session:
    def __init__(self, *outcomes):
        self.outcomes, self.posts = list(outcomes), 0

    def post(self, *args, **kwargs):
        self.posts += 1
        outcome = self.outcomes.pop(0)
        if isinstance(outcome, Exception):
            raise outcome
        return outcome


def make_client(session, waits):
    return MondayClient(token="t", session=session, sleep=waits.append)


def test_rate_limit_waits_as_asked_then_retries():
    limited = Response(200, {"errors": [{"message": "Complexity budget exhausted",
                                         "extensions": {"code": "COMPLEXITY_BUDGET_EXHAUSTED",
                                                        "retry_in_seconds": 17}}]})
    waits = []
    session = Session(limited, Response(200, {"data": {"ok": 1}}))
    assert make_client(session, waits).execute("q", safe_to_repeat=False) == {"ok": 1}
    assert waits == [17.0]


def test_timeout_on_create_is_not_retried():
    session = Session(requests.exceptions.Timeout("slow"))
    with pytest.raises(MondayAPIError):
        make_client(session, []).create_item("1", "n", "g", {})
    assert session.posts == 1


def test_daily_limit_is_not_retried():
    session = Session(Response(429, {"errors": [{"message": "x", "extensions": {"code": "DAILY_LIMIT_EXCEEDED"}}]}))
    with pytest.raises(MondayDailyLimitError):
        make_client(session, []).execute("q")
    assert session.posts == 1


def test_get_items_follows_cursor():
    def raw(i):
        return {"id": i, "name": i, "group": {"id": "g", "title": "G"}, "column_values": [{"id": "c", "text": None}]}

    session = Session(
        Response(200, {"data": {"boards": [{"items_page": {"cursor": "next", "items": [raw("1")]}}]}}),
        Response(200, {"data": {"next_items_page": {"cursor": None, "items": [raw("2")]}}}),
    )
    items = make_client(session, []).get_items("1")
    assert [i.id for i in items] == ["1", "2"] and items[0].values == {"c": ""}


# ---------------------------------------------------------------------------
# Labels the run would create
# ---------------------------------------------------------------------------

def test_missing_labels_are_listed_only_when_creation_is_on():
    items = [item("10", "HDP1", c_year="2023")]
    data = new_data({"key": "HDP1", "Award Year": "2027"}, {"key": "HDP2", "Award Year": "2028"})
    plan = plan_sync(BOARD, items, data, default_config(create_missing_labels=True))
    assert plan.labels_to_create == {"Award Year": ["2027", "2028"]}
    assert plan.summary()["labels_to_create"] == 2
    off = plan_sync(BOARD, items, data, default_config())
    assert off.labels_to_create == {} and len(off.skipped) == 2


# ---------------------------------------------------------------------------
# Values straight from MySQL (not via an xlsx round trip)
# ---------------------------------------------------------------------------

def test_typed_values_plan_the_same_as_text():
    items = [item("10", "HDP1", c_year="2023", c_fund="100", c_end="2024-01-31")]
    text = new_data({"key": "HDP1", "Total Funded": "100.0", "Project End date": "2024-01-31"})
    typed = new_data({"key": "HDP1", "Total Funded": Decimal("100.00"), "Project End date": date(2024, 1, 31)})
    assert plan_sync(BOARD, items, typed, default_config()).updates.empty
    assert plan_sync(BOARD, items, text, default_config()).updates.empty
    typed.loc[0, "Total Funded"] = float("nan")
    assert plan_sync(BOARD, items, typed, default_config()).updates["column"].tolist() == ["Total Funded"]


# ---------------------------------------------------------------------------
# Records that need a look
# ---------------------------------------------------------------------------

def test_needs_a_look_flags_untitled_new_studies_and_tag_like_summaries():
    BOARD_T = Board("1", "T", {"G": "g"}, [Column("name", "Name", "name"), Column("t", "Title", "text"),
                                           Column("s", "Summary", "text")])
    data = pd.DataFrame([
        {"key": "NEW1", "Title": "-", "Summary": "ok"},
        {"key": "NEW2", "Title": "Has one", "Summary": "ok"},
        {"key": "OLD1", "Title": "-", "Summary": "to mal<e sure"},
        {"key": "OLD2", "Title": "-", "Summary": "a < b and c > d"},
    ])
    plan = plan_sync(BOARD_T, [item("1", "OLD1"), item("2", "OLD2")], data, default_config())
    found = needs_a_look(data, plan)
    assert found[["key", "column"]].values.tolist() == [["NEW1", "Title"], ["OLD1", "Summary"]]


# ---------------------------------------------------------------------------
# A whole run
# ---------------------------------------------------------------------------

class BoardClient(FakeClient):
    def __init__(self, items, fail_on=None):
        super().__init__(fail_on)
        self._items = items

    def get_board(self, board_id):
        return BOARD

    def get_items(self, board_id, column_ids=None):
        return self._items


def run_data():
    items = [item("10", "HDP1", c_year="2023", c_fund="100"), item("11", "GONE")]
    return items, new_data({"key": "HDP1", "Total Funded": "250"}, {"key": "HDP2"})


def test_dry_run_changes_nothing():
    items, data = run_data()
    client = BoardClient(items)
    run = run_board_sync(client, "5", data, default_config(), apply=False, max_move_fraction=1)
    assert client.calls == [] and run.dry_run and run.applied is None
    assert len(run.plan.update_values) == 1


def test_apply_refuses_the_production_board_without_opt_in():
    items, data = run_data()
    client = BoardClient(items)
    with pytest.raises(SyncRefused):
        run_board_sync(client, "1953661502", data, default_config(), apply=True)
    assert client.calls == []
    run_board_sync(client, "1953661502", data, default_config(), apply=False)   # reading is fine


def test_apply_is_withheld_when_the_plan_looks_wrong():
    items = [item(str(i), f"K{i}") for i in range(10)]
    client = BoardClient(items)
    run = run_board_sync(client, "5", new_data({"key": "K0"}), default_config(), apply=True)
    assert run.problems and run.applied is None and client.calls == []
    assert "NOT applied" in format_sync_message(run)


def test_message_reports_counts_labels_and_what_is_left():
    items, data = run_data()
    data.loc[1, "Award Year"] = "2030"
    config = default_config(create_missing_labels=True)
    run = run_board_sync(BoardClient(items), "5", data, config, apply=True, max_move_fraction=1)
    text = format_sync_message(run, "s3://bucket/reports/")
    assert "applied" in text and "Updated: 1 studies (1 cells)" in text
    assert "Added: 1 new studies (group 'To be Added')" in text
    assert "Marked for deletion: 1 (group 'To be Deleted')" in text
    assert "Labels created: Award Year: 2030" in text and "s3://bucket/reports/" in text

    out_of_time = run_board_sync(BoardClient(items), "5", data, config, apply=True, max_move_fraction=1,
                                 deadline=time.monotonic() - 1)
    text = format_sync_message(out_of_time)
    assert "Ran out of time: 3 writes left" in text and "Updated: 0 studies" in text

    dry = format_sync_message(run_board_sync(BoardClient(items), "5", data, config, max_move_fraction=1))
    assert "dry run" in dry and "To update: 1 studies" in dry and "Labels to create" in dry
