"""
Sync a generated Monday Studies Board file onto a monday.com board via the API.

The API replacement for compare_monday_studies_board.py plus the manual upload:
reads the live board, backfills missing emails from it, compares, writes the
audit CSVs, and -- only with --apply -- updates changed cells, adds new studies
to --new-group, and moves studies no longer in the data to --missing-group.

Without --apply nothing on monday.com changes.

Usage:
    export MONDAY_API_TOKEN=...     # or put it in metadata-sync/.env
    python scripts/sync_monday_studies_board.py \\
        --board-id 1234567890 \\
        --new-board /path/to/MondayStudiesBoard_2026-11-24.xlsx \\
        --output-dir /path/to/output
    # review the CSVs, try a few writes, then run the rest:
    python scripts/sync_monday_studies_board.py ... --apply --limit 5
    python scripts/sync_monday_studies_board.py ... --apply
"""

import logging
import sys
from datetime import datetime
from pathlib import Path

import click
import pandas as pd
from dotenv import load_dotenv

REPO_ROOT = Path(__file__).resolve().parent.parent
sys.path[:0] = [str(REPO_ROOT / "monday_studies_board_lambda")]

from monday_api import MondayAPIError, MondayClient, apply_plan, check_plan  # noqa: E402
from studies_sync import (  # noqa: E402
    DEFAULT_MISSING_GROUP,
    DEFAULT_NEW_GROUP,
    PRODUCTION_BOARD_IDS,
    build_plan,
    default_config,
    needs_a_look,
    reports,
)

logging.basicConfig(
    level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s", stream=sys.stdout
)
logger = logging.getLogger(__name__)


def read_new_board(path: Path) -> pd.DataFrame:
    """The Lambda's xlsx, read as text so IDs and codes keep their exact form."""
    df = pd.read_excel(path, dtype=str, keep_default_na=False)
    df = df.drop(columns=["index"], errors="ignore")
    logger.info("New data (%s): %d rows", path.name, len(df))
    return df


def write_reports(output_dir: Path, tables: dict) -> None:
    for name, table in tables.items():
        table.to_csv(output_dir / name, index=False)
    logger.info("Reports written to %s", output_dir)


@click.command()
@click.option("--board-id", required=True, help="Target board.")
@click.option("--new-board", required=True, type=click.Path(exists=True, dir_okay=False, path_type=Path),
              help="Local copy of the Lambda's MondayStudiesBoard_<date>.xlsx from S3.")
@click.option("--output-dir", type=click.Path(file_okay=False, path_type=Path), default=None,
              help="Where to write the reports. Default: monday_sync_<timestamp> beside --new-board.")
@click.option("--apply", "do_apply", is_flag=True, help="Write the changes to monday.com.")
@click.option("--limit", type=click.IntRange(min=1), default=None,
              help="With --apply: at most this many updates, creates and moves each.")
@click.option("--new-group", default=DEFAULT_NEW_GROUP, show_default=True, help="Group for new studies.")
@click.option("--missing-group", default=DEFAULT_MISSING_GROUP, show_default=True,
              help="Group for studies on the board but not in the new data.")
@click.option("--board-key-column", default="Name", show_default=True,
              help="Board column holding the study key.")
@click.option("--protect-group", "protected_groups", multiple=True,
              help="Never move items out of this group. Repeatable.")
@click.option("--exclude-column", "exclude_columns", multiple=True, help="Never write this column. Repeatable.")
@click.option("--keep-on-blank", multiple=True,
              help="Do not replace this column's board value with a blank. Repeatable.")
@click.option("--create-missing-labels", is_flag=True,
              help="Let monday add status/dropdown labels the board does not have yet.")
@click.option("--max-move-fraction", type=click.FloatRange(0, 1), default=0.05, show_default=True,
              help="Refuse to apply if more than this share of board items would be moved.")
@click.option("--allow-production", is_flag=True, help="Allow --apply against the production board.")
@click.option("--debug", is_flag=True)
def main(board_id, new_board, output_dir, do_apply, limit, new_group, missing_group, board_key_column,
         protected_groups, exclude_columns, keep_on_blank, create_missing_labels, max_move_fraction,
         allow_production, debug):
    if debug:
        logging.getLogger().setLevel(logging.DEBUG)
    load_dotenv(REPO_ROOT / ".env")

    if do_apply and board_id in PRODUCTION_BOARD_IDS and not allow_production:
        raise click.UsageError(f"Board {board_id} is production; add --allow-production to write to it.")
    if new_group == missing_group:
        raise click.UsageError("--new-group and --missing-group must differ.")

    out_dir = output_dir or new_board.parent / f"monday_sync_{datetime.now():%Y-%m-%d_%H%M%S}"
    out_dir.mkdir(parents=True, exist_ok=True)

    config = default_config(
        new_group=new_group, missing_group=missing_group, board_key_column=board_key_column,
        protected_groups=protected_groups, exclude_columns=exclude_columns,
        keep_on_blank=keep_on_blank, create_missing_labels=create_missing_labels,
    )

    try:
        client = MondayClient()
        logger.info("---- STEP 1: Reading new data + live board, backfilling emails, comparing")
        new_df = read_new_board(new_board)
        board, plan, data, email_updates = build_plan(client, board_id, new_df, config)

        logger.info("---- STEP 2: Writing reports")
        needs_look = needs_a_look(data, plan)
        write_reports(out_dir, {**reports(plan, data, email_updates), "needs_a_look.csv": needs_look})
        data.to_excel(out_dir / "MondayStudiesBoard_FINAL.xlsx", index=False)

        for name, value in plan.summary().items():
            logger.info("  %-16s %d", name, value)
        if len(plan.updates):
            logger.info("Cells to update, by column:\n%s", plan.updates["column"].value_counts().to_string())
        if len(plan.skipped):
            logger.warning("Skipped, by reason:\n%s", plan.skipped["reason"].value_counts().to_string())
        for column, labels in plan.labels_to_create.items():
            logger.info("Label(s) to be created on '%s': %s", column, ", ".join(labels))
        if len(needs_look):
            logger.warning("Needs a look (%d):\n%s", len(needs_look), needs_look.to_string(index=False))
        if plan.data_columns_not_written:
            logger.info("Columns never written: %s", "; ".join(plan.data_columns_not_written))
        for title in (new_group, missing_group):
            if title not in board.groups:
                logger.warning("Board has no group '%s' yet -- --apply will create it", title)

        problems = check_plan(plan, max_move_fraction)
        for problem in problems:
            logger.error(problem)

        if not do_apply:
            logger.info("---- Dry run: nothing was changed on monday.com (use --apply to write)")
            return
        if problems:
            raise click.ClickException("Not applying -- see the errors above.")

        logger.info("---- STEP 3: Applying to board '%s'", board.name)
        result = apply_plan(client, board, plan, config, limit=limit)
        log = result.log
        log_file = out_dir / f"apply_log_{datetime.now():%H%M%S}.csv"
        log.to_csv(log_file, index=False)
        failed = int((log["status"] == "error").sum())
        logger.info("%d write(s) succeeded, %d failed -> %s", len(log) - failed, failed, log_file)
        if failed:
            raise click.ClickException(f"{failed} write(s) failed; re-running retries what is left.")
    except (MondayAPIError, ValueError) as e:
        raise click.ClickException(str(e))


if __name__ == "__main__":
    main()
