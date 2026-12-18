"""
Monday Studies Board builder and updater — monthly/on-demand Lambda entry point.

1. Reads the study_summary MySQL table (built by mysql_tables_sync_lambda),
   restores Monday's display column names, and writes the ready-to-upload
   xlsx (full file + Monday's row-limited batches) to S3.
2. If MONDAY_BOARD_ID is set, syncs that data onto the monday.com board through
   the API: updates changed cells, adds new studies to the "To be Added" group,
   and moves studies no longer in the data to "To be Deleted". Nothing is
   ever deleted. Email backfill and the comparison use the *live* board, so
   human edits since the last sync are seen. Dry run unless APPLY=true.

study_summary already applies every encoding Monday needs (study_type,
Location, date normalisation, Y/N flags -- see mysql_tables_sync_lambda/tables/
study_summary.py _prepare_for_mysql), so there is no transformation logic left
to redo here.

Output (s3://<S3_BUCKET>/<OUTPUT_PREFIX>/)
--------------------------------------------
- MondayStudiesBoard_<today>.xlsx                                  (full file)
- MondayStudiesBoard_<today>_batch_<n>_records_<start>_to_<end>.xlsx (Monday import batches)
- sync_reports/<today>_<time>/*.csv   (what changed, new items, moves, skipped,
  needs_a_look, apply_log; contain contact emails -- keep the bucket private)

Environment variables
---------------------
  MONDAY_API_TOKEN       monday.com API token (to move to a secrets store)
  MONDAY_BOARD_ID        board to sync; unset = build the xlsx only
  APPLY                  "true" to write to the board; anything else = dry run.
                         An invocation event {"apply": false} forces a dry run.
  ALLOW_PRODUCTION_BOARD "true" to allow writing to the production board
  CREATE_MISSING_LABELS  "true" to let monday add status/dropdown labels
  NEW_GROUP / MISSING_GROUP   default "To be Added" / "To be Deleted"
  PROTECT_GROUPS, KEEP_ON_BLANK, EXCLUDE_COLUMNS   comma-separated lists
  MAX_MOVE_FRACTION      refuse to apply if more than this share of board items
                         would be moved (default 0.05)
  TIME_MARGIN_SECONDS    stop writing this long before the Lambda timeout
                         (default 150); what is left is done by the next run

Lambda packaging notes
-----------------------
Include these alongside lambda_function.py when deploying (flat, no package
wrapper -- same convention as mysql_tables_sync_lambda):
  column_mapping.py  db.py  notify.py  studies_sync.py  monday_api/

Slack notifications
--------------------
Set SLACK_WEBHOOK_URL to a Slack incoming webhook URL to get a message when
the run finishes (success or failure). Unset = notifications disabled.
"""

import io
import json
import logging
import os
import time
from datetime import date, datetime

import boto3
import pandas as pd
from dotenv import load_dotenv

from monday_api import MondayAPIError, MondayClient
from column_mapping import DATE_COLUMNS, DROP_COLUMNS, KEY_COLUMN, MYSQL_TO_DISPLAY, PASSTHROUGH_RENAME
from db import connect_mysql
from notify import notify_slack
from studies_sync import (
    DEFAULT_MISSING_GROUP, DEFAULT_NEW_GROUP, SyncRefused, default_config,
    format_sync_message, reports, run_board_sync,
)

load_dotenv()

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s", force=True)
logger = logging.getLogger(__name__)

S3_BUCKET = os.getenv("S3_BUCKET", "heal-dashboard-snapshots")
OUTPUT_PREFIX = os.getenv("OUTPUT_PREFIX", "monday_studies_board/outputs")
STUDY_SUMMARY_TABLE = os.getenv("STUDY_SUMMARY_TABLE", "study_summary")

# Monday's import row limit, per batch file.
BATCH_SIZE = 1000

DEFAULT_TIME_MARGIN_SECONDS = 150


def _env_flag(name: str) -> bool:
    return os.getenv(name, "").strip().lower() in ("1", "true", "yes")


def _env_list(name: str) -> tuple:
    return tuple(v.strip() for v in os.getenv(name, "").split(",") if v.strip())


def read_study_summary(conn, table: str = STUDY_SUMMARY_TABLE) -> pd.DataFrame:
    """Read study_summary and restore Monday Board display column names."""
    cur = conn.cursor()
    cur.execute(f"SELECT * FROM `{table}`")
    cols = [d[0] for d in cur.description]
    df = pd.DataFrame(cur.fetchall(), columns=cols)
    cur.close()

    df.rename(columns=MYSQL_TO_DISPLAY, inplace=True)
    logger.info("%s: %d rows, %d columns", table, len(df), len(df.columns))
    return df


def prepare_for_export(df: pd.DataFrame) -> pd.DataFrame:
    """
    Final column renames + the Monday-upload blank failsafe. No re-derivation
    of study_type/Location/dates/flags -- study_summary already did that.

    Date-type Monday columns (DATE_COLUMNS) are exempt from the dash fill: a
    literal "-" isn't a parseable date, so Monday's import wouldn't write it
    to the cell anyway -- it'd just silently drop it, which both defeats the
    failsafe's point and makes the source file look like it has real dashes
    where it doesn't. Left genuinely blank instead.
    """
    d = df.rename(columns=PASSTHROUGH_RENAME).drop(columns=DROP_COLUMNS, errors="ignore")

    value_columns = [c for c in d.columns if c != KEY_COLUMN and c not in DATE_COLUMNS]
    d[value_columns] = d[value_columns].fillna("-")
    d[value_columns] = d[value_columns].replace("", "-")

    d.reset_index(drop=True, inplace=True)
    d.index.name = "index"
    return d


def write_batches_to_s3(s3_client, df: pd.DataFrame, bucket: str, prefix: str, today: str) -> list[str]:
    """Writes the full file plus Monday-import-sized batches; returns the keys written."""
    written = []

    def _put(name: str, frame: pd.DataFrame) -> None:
        buf = io.BytesIO()
        frame.to_excel(buf, engine="xlsxwriter", index=True)
        key = f"{prefix}/{name}"
        s3_client.put_object(Bucket=bucket, Key=key, Body=buf.getvalue())
        written.append(key)

    _put(f"MondayStudiesBoard_{today}.xlsx", df)

    n_batches = (len(df) - 1) // BATCH_SIZE + 1
    for i in range(n_batches):
        start, end = i * BATCH_SIZE, min((i + 1) * BATCH_SIZE, len(df))
        _put(f"MondayStudiesBoard_{today}_batch_{i + 1}_records_{start + 1}_to_{end}.xlsx", df.iloc[start:end])

    return written


def write_sync_reports(s3_client, run, bucket: str, prefix: str) -> str:
    """Audit CSVs for one sync run; returns the s3:// location."""
    stamp = datetime.now().strftime("%Y-%m-%d_%H%M%S")
    folder = f"{prefix}/sync_reports/{stamp}"
    tables = {**reports(run.plan, run.data, run.email_updates), "needs_a_look.csv": run.needs_look}
    if run.applied is not None:
        tables["apply_log.csv"] = run.applied.log
    for name, table in tables.items():
        s3_client.put_object(Bucket=bucket, Key=f"{folder}/{name}", Body=table.to_csv(index=False).encode("utf-8"))
    return f"s3://{bucket}/{folder}/"


def sync_to_board(s3_client, data: pd.DataFrame, apply: bool, deadline: float | None):
    """Sync the built data onto the monday.com board named by MONDAY_BOARD_ID."""
    config = default_config(
        new_group=os.getenv("NEW_GROUP", DEFAULT_NEW_GROUP),
        missing_group=os.getenv("MISSING_GROUP", DEFAULT_MISSING_GROUP),
        protected_groups=_env_list("PROTECT_GROUPS"),
        exclude_columns=_env_list("EXCLUDE_COLUMNS"),
        keep_on_blank=_env_list("KEEP_ON_BLANK"),
        create_missing_labels=_env_flag("CREATE_MISSING_LABELS"),
    )
    run = run_board_sync(
        MondayClient(), os.environ["MONDAY_BOARD_ID"], data, config, apply=apply, deadline=deadline,
        max_move_fraction=float(os.getenv("MAX_MOVE_FRACTION", "0.05")),
        allow_production=_env_flag("ALLOW_PRODUCTION_BOARD"),
    )
    location = write_sync_reports(s3_client, run, S3_BUCKET, OUTPUT_PREFIX)
    return run, location


def run(event: dict | None = None, deadline: float | None = None) -> dict:
    conn = connect_mysql()
    try:
        raw = read_study_summary(conn)
    finally:
        conn.close()

    final = prepare_for_export(raw)

    key_counts = final.groupby(KEY_COLUMN).size()
    duplicate_keys = int((key_counts > 1).sum())
    if duplicate_keys:
        logger.warning("%d key(s) appear more than once in study_summary -- investigate", duplicate_keys)

    s3 = boto3.client("s3")
    today = date.today().strftime("%Y-%m-%d")
    written = write_batches_to_s3(s3, final, S3_BUCKET, OUTPUT_PREFIX, today)

    result = {
        "rows": len(final),
        "duplicate_keys": duplicate_keys,
        "files_written": written,
    }

    if os.getenv("MONDAY_BOARD_ID"):
        # The environment decides whether to write; an event can only make a run safer.
        apply = _env_flag("APPLY") and (event or {}).get("apply") is not False
        try:
            sync, location = sync_to_board(s3, final, apply, deadline)
            result["sync_message"] = format_sync_message(sync, location)
            result["sync"] = {**sync.plan.summary(), "applied": sync.applied is not None,
                              "problems": sync.problems, "reports": location}
            if sync.applied is not None:
                result["sync"].update(failed=sync.applied.failed, remaining=sync.applied.remaining,
                                      stopped=sync.applied.stopped)
        except (SyncRefused, MondayAPIError, ValueError) as e:
            logger.exception("Monday board sync failed")
            result["sync_error"] = str(e)
    return result


def _deadline(context) -> float | None:
    """time.monotonic() value after which no new board write should start."""
    margin = float(os.getenv("TIME_MARGIN_SECONDS", DEFAULT_TIME_MARGIN_SECONDS))
    remaining_ms = getattr(context, "get_remaining_time_in_millis", None)
    if remaining_ms is None:
        return None
    return time.monotonic() + remaining_ms() / 1000 - margin


def lambda_handler(event, context):
    try:
        result = run(event if isinstance(event, dict) else {}, deadline=_deadline(context))
        logger.info("Monday Studies Board build complete: %s", {k: v for k, v in result.items() if k != "sync_message"})
        built = (f"Monday Studies Board build complete — {result['rows']} rows, "
                 f"{len(result['files_written'])} file(s) written")
        if "sync_error" in result:
            notify_slack(f":white_check_mark: {built}\n:x: Board sync failed — {result['sync_error']}")
            return {"statusCode": 500, "body": json.dumps(result)}
        notify_slack(f":white_check_mark: {built}" + (f"\n{result['sync_message']}" if "sync_message" in result else ""))
        return {"statusCode": 200, "body": json.dumps(result)}
    except Exception as e:
        logger.exception("Monday Studies Board build failed")
        notify_slack(f":x: Monday Studies Board build failed — {e}")
        return {"statusCode": 500, "body": json.dumps({"error": str(e)})}


# ---------------------------------------------------------------------------
# Script entry point (local testing — needs DB_HOST etc. reachable directly,
# e.g. via VPN, not an SSH tunnel)
# ---------------------------------------------------------------------------

if __name__ == "__main__":
    print(json.dumps(run(), indent=2))
