# monday_api

Shared monday.com library for the Lambdas and local scripts in this repo.

| Module | What it does |
|---|---|
| `client.py` | GraphQL client: read a board and its items, create groups and items, change column values, move items. Waits out rate limits. No delete operation. |
| `columns.py` | Per-column-type comparison and encoding (text, long_text, numbers, status, dropdown, date). |
| `sync.py` | `plan_sync()` compares a DataFrame with a board; `apply_plan()` writes the plan. |

Studies-board specifics (group names, email backfill, reports) are in
`monday_studies_board_lambda/studies_sync.py`.

## How a sync behaves

- Rows are matched by key: the item name by default, or `board_key_column`.
- Columns are matched by **title**, so one config works on boards whose column
  IDs differ. Data columns with no matching writable column are listed, not
  written. Connect-board, mirror, subitem and creation-log columns are never
  written.
- Changed cells are updated in place. New rows are created in `new_group`.
  Items no longer in the data are moved to `missing_group`. Nothing is deleted.
- The new data wins, including when it is blank, except for the backfilled
  Contact Email and any `keep_on_blank` column.
- A key that appears twice (in the data or on the board) is skipped and
  reported. So is a value the column cannot hold, such as a status label the
  board does not have.
- The plan is rebuilt from the live board on every run, so re-running after a
  failure does only what is left.

## Running the studies board sync locally

Needs `pandas openpyxl requests click python-dotenv`, and `MONDAY_API_TOKEN` in
the environment or in the repo's `.env`.

```bash
# dry run: writes reports, changes nothing
python scripts/sync_monday_studies_board.py --board-id <id> --new-board <MondayStudiesBoard_date.xlsx>
# try a few writes, then all of them
python scripts/sync_monday_studies_board.py ... --apply --limit 5
python scripts/sync_monday_studies_board.py ... --apply
```

Reports: `changes_long.csv` (item, column, old and new value), `new_items.csv`,
`moves.csv`, `skipped.csv`, `email_updates.csv`, `research_focus_changes.csv`,
`study_type_breakdown.csv`, `MondayStudiesBoard_FINAL.xlsx`, and with
`--apply`, `apply_log_<time>.csv`. They contain contact emails; keep them out of
the repo.

`--apply` refuses the production board without `--allow-production`, and
refuses any plan that would move more than `--max-move-fraction` (5%) of items.

Tests: `pytest tests/test_monday_sync.py` (offline).

## Rollout

1. **Test board (now).** Dry run, `--apply --limit 5`, check in monday, full
   `--apply`, then another dry run, which should show nothing left to do. A
   duplicate of the production board *with items* gives a realistic test; check
   its automations and connect-board columns first.
2. **Test Lambda.** `monday_studies_board_lambda` builds the data from
   `study_summary` as now, then calls `studies_sync.build_plan()`, writes the
   reports to S3 and applies. Each Lambda zip is flat, so the deploy workflow
   has to copy `monday_api/` into the Lambda folder before zipping and add
   `monday_api/**` to its path filters. New settings: `MONDAY_API_TOKEN`,
   `MONDAY_BOARD_ID`, and a switch for dry run versus apply. A large first run
   makes one call per changed item, so watch the 15-minute Lambda limit.
3. **Production.** Merge to `main` and point the production Lambda at the
   production board.
