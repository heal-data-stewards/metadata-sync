# monday_api

monday.com library used by the studies board Lambda and the local sync script. It lives inside `monday_studies_board_lambda/` because each Lambda deploys as a flat zip of its own folder.

| Module | What it does |
|---|---|
| `client.py` | GraphQL client: read a board and its items, create groups and items, change column values, move items. Waits out rate limits. No delete operation. |
| `columns.py` | Per-column-type comparison and encoding (text, long_text, numbers, status, dropdown, date). |
| `sync.py` | `plan_sync()` compares a DataFrame with a board; `apply_plan()` writes the plan (new items, then moves, then cell updates) and stops cleanly at a deadline. |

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

## The Lambda

`monday_studies_board_lambda` builds the data from `study_summary`, writes the
xlsx files to S3 as before, then, if `MONDAY_BOARD_ID` is set, syncs the data
onto that board and posts the result to Slack. It uses `studies_sync.run_board_sync()`,
the same code the local script uses.

| Setting | Meaning |
|---|---|
| `MONDAY_API_TOKEN` | monday.com token (to move to a secrets store) |
| `MONDAY_BOARD_ID` | Board to sync. Unset = files only. |
| `APPLY` | `true` to write. Anything else is a dry run. An event `{"apply": false}` forces a dry run; an event can never turn writing on. |
| `ALLOW_PRODUCTION_BOARD` | Must be `true` to write to the production board. |
| `CREATE_MISSING_LABELS` | `true` lets monday add status/dropdown labels; the Slack message lists the ones it created. |
| `NEW_GROUP`, `MISSING_GROUP` | Defaults "To be Added" and "To be Deleted". |
| `PROTECT_GROUPS`, `KEEP_ON_BLANK`, `EXCLUDE_COLUMNS` | Comma-separated lists. |
| `MAX_MOVE_FRACTION` | Default 0.05: a plan that would move more than this share of items is not applied. |
| `TIME_MARGIN_SECONDS` | Default 150: stop starting writes this long before the Lambda times out. The next run does the rest. |

The Lambda timeout should be set to the maximum (15 minutes). A first full sync
of a stale board makes one call per changed item and takes about 50 minutes, so
it needs several runs; later runs touch far fewer items.

Reports for each run (`changes_long.csv`, `new_items.csv`, `moves.csv`,
`skipped.csv`, `needs_a_look.csv`, `apply_log.csv`, ...) go to
`s3://<S3_BUCKET>/<OUTPUT_PREFIX>/sync_reports/<date>_<time>/`. They contain
contact emails; keep the bucket private.

"Needs a look" lists records that are written but look wrong: new studies with
no title, and Summary text containing `<` followed by a letter (monday reads it
as an HTML tag and cuts the cell there).

## Rollout

1. **Test board.** Done: dry run, `--apply --limit 3`, repeat dry run, full
   `--apply`, final dry run (one cell left, the `<` case above).
2. **Test Lambda.** Point `monday_studies_board_test` at the sandbox board with
   `APPLY=true` once a dry run looks right.
3. **Production.** Merge to `main`, point the production Lambda at the
   production board and set `ALLOW_PRODUCTION_BOARD=true` only when ready. Decide
   first what happens to `Platform Reg Time` blanks (`KEEP_ON_BLANK`) and
   whether `CREATE_MISSING_LABELS` should be on.
