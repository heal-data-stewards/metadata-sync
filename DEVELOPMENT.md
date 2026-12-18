# Development guide

How to change code in this repo and get it into the test and production Lambdas. See [README.md](README.md) for what each folder is.

## The short version

1. Branch from `develop` into your own branch (`feat/<name>` for a feature, `fix/<name>` for a bug).
2. Commit and push your branch. **Nothing deploys yet.**
3. Open a PR into `develop`. When it is merged, the **test** Lambdas are deployed automatically.
4. Check the change on the test Lambdas.
5. Open a PR from `develop` into `main`. When it is merged and the production deploy is approved, the **production** Lambdas are deployed.

```
feat/my-change ──PR──► develop ──auto deploy──► *_test Lambdas
                          │
                          └──PR──► main ──approval + deploy──► production Lambdas
```

Don't commit straight to `develop` or `main`, and don't deploy from your laptop.

## Branches

| Branch | Purpose | Deploys to |
|---|---|---|
| `feat/*`, `fix/*` | Your work. Create them from `develop`. | Nothing |
| `develop` | Integration branch for work ready to test. | The `_test` Lambdas |
| `main` | What is running in production. | The production Lambdas |

```bash
git checkout develop && git pull
git checkout -b feat/short-description     # or fix/short-description
# ...work, commit...
git push -u origin feat/short-description
gh pr create --base develop
```

- Keep a PR to one change. A reviewer should be able to say what it does in a sentence.
- If `develop` has moved on, merge it into your branch before opening the PR.
- `main` requires one approving review on a PR. `develop` has no branch protection, so the rule above is a convention. Please follow it.
- The PR from `develop` to `main` carries **everything** that has been merged into `develop` since the last release. Look through its file list before approving, and don't release work that hasn't been checked on the test Lambdas.
- For an urgent production fix, branch from `main` and PR into `main`, then merge `main` back into `develop` so the fix isn't lost.

## How deploys work

The workflow is [.github/workflows/deploy-lambdas.yml](.github/workflows/deploy-lambdas.yml). It runs on every push to `develop` or `main` (a merged PR is a push) and only deploys the Lambdas whose folder changed in that push.

| Folder changed | `develop` deploys | `main` deploys |
|---|---|---|
| `mysql_tables_sync_lambda/` | `mysql_tables_sync_test` | `mysql_tables_sync` |
| `query_mysql_tables_lambda/` | `query_mysql_tables_test` | `query_mysql_tables` |
| `monday_package_board_lambda/` | `monday_package_board_test` | `monday_package_board` |
| `monday_studies_board_lambda/` | `monday_studies_board_test` | `monday_studies_board` |

- A deploy zips the whole Lambda folder and replaces the function code. It does not change the function's configuration, environment variables, or layers. Change those in AWS.
- **Production deploys pause for approval.** The jobs for `main` use the `production` GitHub environment, whose required reviewers are set under Settings > Environments. Approve the run in the Actions tab.
- Changes outside the four folders (`scripts/`, `notebooks/`, `mysql_code/`, docs, tests) are not deployed. A push that only touches those does nothing.
- Watch the run in the repo's Actions tab. A job that fails at "Wait for update to complete" means the function update itself failed. Check the function in AWS.
- `monday_api/` lives inside `monday_studies_board_lambda/` for this reason: the deploy zips each Lambda folder on its own, so shared code a Lambda imports has to be inside that folder. The local script `scripts/sync_monday_studies_board.py` imports it from there.
- `query_progress_tracker_table_lambda/` and `mds_data_sync/mds_data_sync_lambda/` are not in the workflow. Deploy those by hand.

## Test and production are different

Merging to `develop` is safe because the test Lambdas write to different places. This is set per function with environment variables in AWS, not in the code:

- `mysql_tables_sync` has `DB_ENVIRONMENT`. When it is `test` (the default), every table is written to the `tempspace` database. When it is `production`, tables listed in `TABLE_PRODUCTION_DB` in `lambda_function.py` are written to `healstudies`. Tables not on that list still go to `tempspace`.
- Reports are written under an S3 prefix scoped by the same variable.
- The HEAL dashboard front end calls the **test** query endpoint (`query_mysql_tables_test`), so a change there is visible to dashboard users as soon as it is merged to `develop`.

When you add a table, decide its production home and add it to `TABLE_PRODUCTION_DB`. Otherwise it silently stays in `tempspace` in production.

`monday_package_board` only writes files to S3. `monday_studies_board` also syncs the studies board through the monday.com API when `MONDAY_BOARD_ID` is set, and writes only when `APPLY=true`. It refuses the production board unless `ALLOW_PRODUCTION_BOARD=true`. Keep the test function on the sandbox board. The same sync can be run by hand with `scripts/sync_monday_studies_board.py`, a dry run by default (`--apply` to write, and `--allow-production` for the production board). The settings are listed in `monday_studies_board_lambda/monday_api/README.md`.

## Lambda conventions

- The entry point is `lambda_function.py` in the folder root with a `lambda_handler`. Don't name it `lambda_handler.py`.
- Folders are flat (no package wrapper). Modules import each other by plain name.
- Dependencies are provided mostly by Lambda layers. `requirements.txt` documents them. The workflow does not run `pip install`, so a new dependency also needs adding to the layer in AWS.
- Several Lambdas list their packaging files in the `lambda_function.py` docstring. Update that list when you add a module.
- Secrets and endpoints come from environment variables. Locally they come from a git-ignored `.env`. Never commit a token, key, password, or an `.env` file. Some folders have a `.env-sample` to copy.
- `mysql_tables_sync_lambda` runs tables in dependency order (`TABLE_REGISTRY` in `lambda_function.py`). When you add a table, put it after the tables it reads. To add one:
  1. Add `tables/<your_table>.py` with `update_<your_table>(...) -> dict`.
  2. Add a `_run_<your_table>` function and a `TABLE_REGISTRY` entry.
  3. Add it to `TABLE_PRODUCTION_DB` once its production home is decided.

## Adding a new Lambda to the workflow

The commented-out `function_c` block in the workflow is the template. Do all four things:

1. Add the folder under `on.push.paths`.
2. Add a filter and an `outputs` entry in the `changes` job.
3. Copy the deploy job and set the two function names (`<name>_test` for `develop` and `<name>` for `main`).
4. Create both functions in AWS first, and make sure the GitHub Actions role can update them.

## Local development and testing

```bash
python -m venv .venv && source .venv/bin/activate
pip install -r <lambda folder>/requirements.txt
cp <lambda folder>/.env-sample .env      # where one exists; then fill in the values
python -m pytest tests/
```

- Tests in `tests/` run offline and need no monday.com or database access. Add tests for logic you change. Most of the data bugs in this project have come from table logic, so a small test with hand-made data pays off.
- Table logic ports from the original Stata and Python programs in `mysql_code/`. If you change what a table produces, check it against those. They are the reference for how the numbers should come out.
- To try a Lambda locally, call its handler from a small script with the same event the Lambda would get (for example `{"table": "study_summary"}`). Point it at `tempspace`, not `healstudies`, unless you mean to change production data.
- Scripts that write to monday.com should be tried on a test board first. Find board IDs and column IDs with `scripts/Monday API Column IDs.py` or the API library.

## Before you open a PR

- [ ] The branch started from an up-to-date `develop`.
- [ ] Tests pass and any new logic has a test.
- [ ] No secrets, `.env` files, local data exports, or board backups are in the diff. These can contain contact emails.
- [ ] If you added a module, table, or environment variable, the Lambda's docstring and this repo's docs mention it.
- [ ] The PR description says what changed, why, and how you checked it. For a change to table logic, say which tables or columns are affected.
