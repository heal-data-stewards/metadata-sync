# metadata-sync

Code used by the MySQL team to manage the HEAL MySQL database (`healstudies`) and the data products built from it: the Monday.com boards, the HEAL dashboard queries, and the QC and Get-the-Data reports.

There are three layers:

1. **Source data** comes from NIH RePORTER, the HEAL Platform metadata service (MDS), research-network documentation, and the `progress_tracker` table.
2. **MySQL tables** are built from that source data. The original logic was written in Stata, then Python scripts (`mysql_code/`). It now runs as a Lambda (`mysql_tables_sync_lambda/`).
3. **Outputs** are Excel files for the Monday boards, API endpoints for the dashboard, and QC/GTD reports.

```
RePORTER / MDS / research-network docs
        │
        ▼
mysql_tables_sync_lambda ──► MySQL tables (reporter, study_lookup_table, engagement_flags, study_summary, ...)
        │                              │
        │                              ├──► query_mysql_tables_lambda       (read-only API for the dashboard)
        │                              └──► monday_studies_board_lambda     (Studies board .xlsx → S3)
        ▼
reports (QC, GTD targets, study metrics) → S3
```

## Folders

### Deployed Lambdas

Each folder is one AWS Lambda with a flat layout, and the entry point is always `lambda_function.py`. Pushing to `develop` deploys the `_test` function and pushing to `main` deploys production. `main` deploys wait for approval in the `production` GitHub environment. The workflow is `.github/workflows/deploy-lambdas.yml` and it is path-filtered, so only the Lambda whose folder changed is deployed.

| Folder | Deployed as | What it does |
|---|---|---|
| `mysql_tables_sync_lambda/` | `mysql_tables_sync` | Builds the MySQL tables. Event `{"table": "<name>"}` runs one table, and `{}` or `{"table": "all"}` runs all of them in dependency order. One module per table lives in `tables/` (`reporter`, `research_networks`, `mysql_merge`, `reporter_dqaudit`, `study_lookup_table`, `engagement_flags`, `alldata`, `study_summary`, plus the report builders `qc_report`, `gtd_targets`, `study_metrics`). Table order matters. See `TABLE_REGISTRY` in `lambda_function.py`. `reporter_lib/` is the RePORTER award segmenter this Lambda uses. |
| `query_mysql_tables_lambda/` | `query_mysql_tables` | Read-only endpoint for named queries (`queries/study_summary.py`) and for downloading or triggering the S3 reports (`queries/reports.py`). The HEAL dashboard calls this. |
| `monday_studies_board_lambda/` | `monday_studies_board` | Reads `study_summary`, restores Monday's column names, and writes `MondayStudiesBoard_<date>.xlsx` (plus row-limited batches) to S3. If `MONDAY_BOARD_ID` is set it then syncs the board through the monday.com API (updates, new studies, studies marked for deletion) and reports the counts to Slack. It writes to the board only when `APPLY=true`. `studies_sync.py` holds the board rules, and `monday_api/` is the monday.com client. |
| `monday_package_board_lambda/` | `monday_package_board` | Builds the Data Package and Data Reuse board files from the CDE mapping report, the platform determination sheet, and live MDS/HSS data, and writes them to S3. |

Not in the deploy workflow:

| Folder | What it is |
|---|---|
| `query_progress_tracker_table_lambda/` | Lambda behind the `progresstrackerv2` API. It returns dashboard metrics and single-study lookups from `progress_tracker`. Redeploy it by hand. |
| `mds_data_sync/mds_data_sync_lambda/` | Pulls from the MDS, calculates CEDAR completion, and feeds the `progress_tracker` table. Deployed by hand as `heal_mds_data_sync`. |
| `mds_data_sync/mds2mongo/` | Older MDS and RePORTER to MongoDB sync scripts. See its own README. |
| `redcap_test_lambda/` | Experiment: fetches a REDCap report through its API. |

### Original table-building code (reference)

| Folder | What it is |
|---|---|
| `mysql_code/stata_scripts/` | The original Stata program tree (`HEAL_00_Master.do` through `HEAL_09`). See `README-stata.md` and `data_flow_diagram.md`. |
| `mysql_code/python_scripts/` | The Python port of the same tree (`HEAL_00` to `HEAL_09`). These ran locally on exported CSVs. The Lambda `tables/` modules replace them, and they remain the reference for what the logic should produce. |
| `mysql_code/sql_scripts/` | `CREATE TABLE` and update statements for `awards`, `engagement_flags`, `pi_emails`, `reporter_dqaudit`, `research_networks`, `study_lookup_table`. |

### Other

| Folder | What it is |
|---|---|
| `reporter/` | Stand-alone RePORTER download and award-segmentation scripts, plus the column rename and delete scripts used before ingest. See `reporter/README`. |
| `notebooks/` | Exploratory and one-off notebooks: study identification logic, Monday board updates from MySQL, package board updates, concept stats, and so on. |
| `reporting/mongodb/` | MongoDB aggregation pipelines for reporting. |
| `tests/` | Offline pytest tests for table logic (for example the `HEAL-Related` rule) and the Monday sync library. |

Local-only items (`venv/`, `reporter/venv/`, `python/lib/`, `monday_boards_layer.zip`, and the layer zip in `query_progress_tracker_table_lambda/`) are environments and Lambda layer packages, not source.

## scripts/

Run these by hand from the repo root. None are deployed.

### Monday Studies board update

The Lambda now does this sync itself. These tools are for running it by hand: the Lambda writes the board file to S3, you download it, then use one of the tools below to push it to the board.

| Script | What it does |
|---|---|
| `sync_monday_studies_board.py` | **Current method (the Lambda uses the same code).** Reads the live board through the API, backfills missing emails, compares it to the generated file, and writes audit CSVs. Only with `--apply` does it update changed cells, add new studies to `--new-group`, and move studies no longer in the data to `--missing-group`. Without `--apply` nothing changes on monday.com. Needs `MONDAY_API_TOKEN` (shell or `.env`). Run it as a dry run first, and use `--allow-production` for the production board. |
| `compare_monday_studies_board.py` | Older manual flow. Takes the Lambda's file and a UI export of the current board, backfills emails, and writes comparison and `new_studies.csv` files for upload through Monday's import. |
| `monday_board_update_from_mysql.py` | Older version of the same idea. Reads `study_summary` from MySQL, compares it with a board export, and writes batched xlsx files for import. |
| `monday_board_update.py` | Original version, built from the exported MySQL CSVs rather than `study_summary`. It is the reference for the board rules, for example the `HEAL-Related` definition. |
| `study_table_logic.py` | Stand-alone version of the study identification logic that creates `study_lookup_table` (study IDs, most recent and first application). |

### Monday API helpers

These are older stand-alone scripts. Each has an API key placeholder at the top that you edit in place and a board ID set in the script. Never commit a real key. For new work prefer `monday_studies_board_lambda/monday_api/`.

| Script | What it does |
|---|---|
| `Monday API Extract.py` | Downloads every item on the studies board, including group, to xlsx. |
| `Monday API Extract PROD_shareable.py` | The same extract for the production board, written to CSV, with API call counting. |
| `Monday API Column IDs.py` | Lists the board's column IDs and the acceptable values for status and dropdown columns. |
| `Monday API update_long.py` | Updates single cells from a long-format CSV (`item_id`, `column_id`, `column_value`). Dates are `yyyy-mm-dd`, and a status or dropdown value the column does not have fails. |
| `Monday API move_group.py` | Moves existing items to another group from a CSV of item ID and group name. |

### MDS and data loading

| Script | What it does |
|---|---|
| `mds_export_flat.py` | Exports a flattened MDS snapshot to Excel with a `StudyData` sheet (one row per study) and a `FieldNames` sheet. Output defaults to `mds_metadata.xlsx`. |
| `mds_export_data_dictionaries.py` | Downloads every data dictionary from the MDS to CSV, with an index file and optional raw JSON and schema-consistency report. |
| `check_data_package_links.py` | Checks the links on a Data Package board for dead, restricted, or spam links. It only reports. Run it occasionally, and it makes one request per link. |
| `upload_pipeline_tables.py` | Uploads the locally produced pipeline CSVs (`study_lookup_table`, `engagement_flags`, `research_networks`, `reporter_dqaudit`, `pi_emails`) to MySQL over an SSH tunnel, then rebuilds `study_summary`. |

`scripts/mds_metadata.xlsx` is an output of `mds_export_flat.py`, not source.

## Configuration

Credentials and endpoints are read from environment variables or a local `.env` (git-ignored). Check each Lambda's code, and any `.env-sample` beside it, for the variables it needs. Slack notifications are enabled by `SLACK_WEBHOOK_URL`.

## Running the tests

```
python -m pytest tests/
```
