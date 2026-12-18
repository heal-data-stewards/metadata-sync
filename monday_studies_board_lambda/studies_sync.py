"""
Studies-board specifics on top of the shared monday_api library: group names,
the email backfill, and the reports.

Lives in the Lambda's directory so the Lambda can import it once it moves from
writing xlsx files to updating the board; for now only
scripts/sync_monday_studies_board.py uses it. It returns DataFrames and writes
nothing itself, so the caller decides whether reports go to disk or S3.
"""

import logging

import pandas as pd

from monday_api import SyncConfig, board_to_dataframe, plan_sync
from monday_api.columns import canonical, is_blank

logger = logging.getLogger(__name__)

DEFAULT_NEW_GROUP = "To be Added"
DEFAULT_MISSING_GROUP = "To be Deleted"

APPL_ID_COLUMN = "Most Recent Appl_ID"
EMAIL_COLUMN = "Contact Email"


def default_config(**overrides) -> SyncConfig:
    settings = {"new_group": DEFAULT_NEW_GROUP, "missing_group": DEFAULT_MISSING_GROUP, **overrides}
    return SyncConfig(**settings)


def backfill_emails(new_df: pd.DataFrame, board_df: pd.DataFrame) -> tuple:
    """
    Where the new data has no Contact Email, take the board's, matching on
    Most Recent Appl_ID. Returns (backfilled copy of new_df, rows filled in).

    Rows without an appl_id are never matched: "-" is not an identifier, and
    joining on it hands one study's email to every other study without one.
    """
    required = {APPL_ID_COLUMN, EMAIL_COLUMN}
    if not required <= set(new_df.columns) or not required <= set(board_df.columns):
        raise ValueError(f"Email backfill needs {sorted(required)} in both the new data and the board")

    def appl_ids(df):
        return df[APPL_ID_COLUMN].map(lambda v: canonical(v, "numbers"))

    board_emails = pd.DataFrame({"appl_id": appl_ids(board_df), "email": board_df[EMAIL_COLUMN]})
    board_emails = board_emails[(board_emails["appl_id"] != "") & ~board_emails["email"].map(is_blank)]
    board_emails = board_emails.sort_values("email", ascending=False).drop_duplicates("appl_id")
    lookup = dict(zip(board_emails["appl_id"], board_emails["email"].str.strip()))

    out = new_df.copy()
    found = appl_ids(out).map(lookup)
    fill = out[EMAIL_COLUMN].map(is_blank) & found.notna()
    out.loc[fill, EMAIL_COLUMN] = found[fill]

    logger.info("Email backfill: %d row(s) filled in from the board", int(fill.sum()))
    columns = [c for c in ("key", APPL_ID_COLUMN, EMAIL_COLUMN) if c in out.columns]
    return out, out.loc[fill, columns]


def build_plan(client, board_id: str, new_df: pd.DataFrame, config: SyncConfig) -> tuple:
    """Read the board, backfill emails, and plan. Returns (board, plan, data, email_updates)."""
    board = client.get_board(board_id)
    logger.info("Board '%s' (%s): reading items", board.name, board.id)
    items = client.get_items(board.id)
    logger.info("  %d items in %d groups", len(items), len(board.groups))

    data, email_updates = backfill_emails(new_df, board_to_dataframe(board, items, config))
    plan = plan_sync(board, items, data, config)
    return board, plan, data, email_updates


def reports(plan, data: pd.DataFrame, email_updates: pd.DataFrame) -> dict:
    """The audit tables for a run, as {file name: DataFrame}."""
    out = {
        "changes_long.csv": plan.updates,
        "new_items.csv": plan.creates,
        "moves.csv": plan.moves,
        "skipped.csv": plan.skipped,
        "email_updates.csv": email_updates,
        "research_focus_changes.csv": plan.updates[plan.updates["column"] == "Research Focus"],
    }
    if "study_type" in data.columns:
        counts = data["study_type"].value_counts()
        out["study_type_breakdown.csv"] = counts.rename_axis("study_type").reset_index(name="count")
    return out
