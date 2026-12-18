"""
Studies-board specifics on top of the shared monday_api library: group names,
the email backfill, and the reports.

Used by both the Lambda (lambda_function.py) and the command-line script
(scripts/sync_monday_studies_board.py). It returns DataFrames and text and
writes nothing itself, so the caller decides whether reports go to disk or S3.
"""

import logging
import re
from dataclasses import dataclass, field

import pandas as pd

from monday_api import SyncConfig, apply_plan, board_to_dataframe, check_plan, plan_sync
from monday_api.columns import canonical, is_blank

logger = logging.getLogger(__name__)

DEFAULT_NEW_GROUP = "To be Added"
DEFAULT_MISSING_GROUP = "To be Deleted"

# Boards that must never be written to without an explicit opt-in.
PRODUCTION_BOARD_IDS = {"1953661502"}  # HEAL Studies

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


# ---------------------------------------------------------------------------
# Data that needs a person to look at it
# ---------------------------------------------------------------------------

# monday reads "<" followed by a letter as the start of an HTML tag and drops
# the rest of a text cell, so such a Summary never matches what was written.
_TAG_START = re.compile(r"<[A-Za-z/]")


def needs_a_look(data: pd.DataFrame, plan) -> pd.DataFrame:
    """Records that will be written but look wrong. Reporting only; nothing is held back."""
    found = []
    if "Title" in plan.creates.columns:
        for _, row in plan.creates.iterrows():
            if is_blank(row["Title"]):
                found.append({"key": row.get("key", ""), "column": "Title",
                              "reason": "new study has no title"})
    if "Summary" in data.columns:
        for key, summary in zip(data["key"], data["Summary"]):
            if _TAG_START.search(str(summary)):
                found.append({"key": key, "column": "Summary",
                              "reason": "contains '<' followed by a letter; monday cuts the text there"})
    return pd.DataFrame(found, columns=["key", "column", "reason"])


# ---------------------------------------------------------------------------
# One full run: plan, check, optionally apply
# ---------------------------------------------------------------------------

class SyncRefused(Exception):
    """The run was not allowed to write, for a reason the caller should show."""


@dataclass
class SyncRun:
    board: object
    plan: object
    data: pd.DataFrame
    email_updates: pd.DataFrame
    needs_look: pd.DataFrame
    config: SyncConfig
    problems: list = field(default_factory=list)
    applied: object = None          # monday_api.ApplyResult once --apply has run
    dry_run: bool = True


def run_board_sync(client, board_id: str, new_df: pd.DataFrame, config: SyncConfig, apply: bool = False,
                   limit: int | None = None, deadline: float | None = None,
                   max_move_fraction: float = 0.05, allow_production: bool = False) -> SyncRun:
    """Read the board, plan, and with `apply` write. Never writes when the plan looks wrong."""
    board_id = str(board_id)
    if apply and board_id in PRODUCTION_BOARD_IDS and not allow_production:
        raise SyncRefused(f"Board {board_id} is production; writing to it needs allow_production")

    board, plan, data, email_updates = build_plan(client, board_id, new_df, config)
    run = SyncRun(board=board, plan=plan, data=data, email_updates=email_updates,
                  needs_look=needs_a_look(data, plan), config=config, problems=check_plan(plan, max_move_fraction),
                  dry_run=not apply)
    if apply and not run.problems:
        run.applied = apply_plan(client, board, plan, config, limit=limit, deadline=deadline)
    return run


# ---------------------------------------------------------------------------
# The summary people read
# ---------------------------------------------------------------------------

def _written(run: SyncRun) -> dict:
    """What actually got written, from the apply log; or what would be, for a dry run."""
    plan = run.plan
    if run.applied is None:
        return {"updated_items": len(plan.update_values), "updated_cells": len(plan.updates),
                "added": len(plan.creates), "stale": len(plan.moves)}
    log = run.applied.log
    ok = log[log["status"] == "ok"]
    ok_updates = set(ok.loc[ok["action"] == "update", "item_id"])
    return {"updated_items": len(ok_updates),
            "updated_cells": int(plan.updates["item_id"].isin(ok_updates).sum()),
            "added": int((ok["action"] == "create").sum()),
            "stale": int((ok["action"] == "move").sum())}


def format_sync_message(run: SyncRun, report_location: str = "", max_listed: int = 10) -> str:
    """Slack text for a run. Counts and study keys only; no contact details."""
    plan, n = run.plan, _written(run)
    if run.problems:
        head = ":warning: Monday Studies Board sync NOT applied"
    elif run.dry_run:
        head = ":mag: Monday Studies Board sync (dry run, nothing changed on monday.com)"
    elif run.applied is not None and (run.applied.failed or run.applied.stopped):
        head = ":warning: Monday Studies Board sync applied with problems"
    else:
        head = ":white_check_mark: Monday Studies Board sync applied"

    verb = "To update" if run.applied is None else "Updated"
    lines = [f"{head} — board '{run.board.name}'"]
    lines += [f"• {p}" for p in run.problems]
    lines.append(f"• {verb}: {n['updated_items']} studies ({n['updated_cells']} cells)")
    lines.append(f"• {'To add' if run.applied is None else 'Added'}: {n['added']} new studies"
                 f" (group '{run.config.new_group}')")
    lines.append(f"• {'To mark' if run.applied is None else 'Marked'} for deletion: {n['stale']}"
                 f" (group '{run.config.missing_group}')")

    if plan.labels_to_create:
        labels = "; ".join(f"{col}: {', '.join(vals)}" for col, vals in plan.labels_to_create.items())
        lines.append(f"• Labels {'to create' if run.applied is None else 'created'}: {labels}")
    if len(plan.skipped):
        reasons = plan.skipped["reason"].value_counts()
        lines.append("• Skipped: " + "; ".join(f"{c} × {r}" for r, c in reasons.items()))
    if len(run.needs_look):
        keys = list(dict.fromkeys(run.needs_look["key"]))
        shown = ", ".join(map(str, keys[:max_listed])) + (" …" if len(keys) > max_listed else "")
        lines.append(f"• Needs a look ({len(keys)}): {shown}")

    if run.applied is not None:
        if run.applied.failed:
            lines.append(f"• Failed writes: {run.applied.failed}")
        if run.applied.stopped == "deadline":
            lines.append(f"• Ran out of time: {run.applied.remaining} writes left; the next run continues")
        elif run.applied.stopped == "daily_limit":
            lines.append(f"• monday.com daily API limit reached: {run.applied.remaining} writes left")
    if report_location:
        lines.append(f"• Reports: {report_location}")
    return "\n".join(lines)
