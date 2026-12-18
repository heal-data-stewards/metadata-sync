"""
Sync a generated DataFrame onto a monday.com board.

Two steps, kept separate so the plan can be reviewed before anything changes:

  plan_sync()   compares the board with the new data. Pure -- no API calls.
  apply_plan()  writes that plan to the board.

The plan has three kinds of change:
  - updates: cells that differ, in long format (one row per item + column)
  - creates: rows not on the board, to be added to `new_group`
  - moves:   board items not in the new data, to be moved to `missing_group`

Because the plan is always rebuilt from the live board, re-running after a
partial failure only does what is still left to do.
"""

import logging
import time
from dataclasses import dataclass, field

import pandas as pd

from monday_api.client import MondayAPIError, MondayDailyLimitError
from monday_api.columns import WRITABLE_TYPES, canonical, encode, is_blank, missing_label

logger = logging.getLogger(__name__)

NAME_COLUMN = "Name"

UPDATE_FIELDS = ["item_id", "key", "group", "column", "column_id", "column_type", "old_value", "new_value"]
MOVE_FIELDS = ["item_id", "key", "from_group", "to_group"]
SKIP_FIELDS = ["key", "item_id", "column", "new_value", "reason"]


@dataclass
class SyncConfig:
    new_group: str
    missing_group: str
    key_column: str = "key"                # column of the new data identifying a row
    board_key_column: str = NAME_COLUMN    # board column holding that same key
    protected_groups: tuple = ()           # items here are never moved to missing_group
    exclude_columns: tuple = ()            # never written
    keep_on_blank: tuple = ()              # a blank new value does not overwrite these
    create_missing_labels: bool = False


@dataclass
class SyncPlan:
    updates: pd.DataFrame
    creates: pd.DataFrame        # wide: the new data's own columns, plus target_group
    moves: pd.DataFrame
    skipped: pd.DataFrame
    update_values: dict          # item id -> {column id: payload}
    create_values: list          # [(key, {column id: payload})]
    board_items: int
    mapped_columns: list = field(default_factory=list)
    data_columns_not_written: list = field(default_factory=list)
    labels_to_create: dict = field(default_factory=dict)   # column title -> labels the board lacks

    def summary(self) -> dict:
        return {
            "board_items": self.board_items,
            "items_to_update": len(self.update_values),
            "cells_to_update": len(self.updates),
            "items_to_create": len(self.creates),
            "items_to_move": len(self.moves),
            "skipped": len(self.skipped),
            "labels_to_create": sum(len(v) for v in self.labels_to_create.values()),
        }


# ---------------------------------------------------------------------------
# Reading the board
# ---------------------------------------------------------------------------

def item_key(item, board, config: SyncConfig) -> str:
    if config.board_key_column == NAME_COLUMN:
        return item.name.strip()
    column = board.column_by_title(config.board_key_column)
    if column is None:
        raise ValueError(f"Board '{board.name}' has no column titled '{config.board_key_column}'")
    return item.values.get(column.id, "").strip()


def board_to_dataframe(board, items: list, config: SyncConfig) -> pd.DataFrame:
    """The board as a table of display text, one column per board column title."""
    rows = []
    for item in items:
        row = {c.title.strip(): item.values.get(c.id, "") for c in board.columns if c.type != "name"}
        row.update({
            NAME_COLUMN: item.name,
            "item_id": item.id,
            "group": item.group_title,
            config.key_column: item_key(item, board, config),
        })
        rows.append(row)
    if rows:
        return pd.DataFrame(rows)
    titles = [c.title.strip() for c in board.columns]
    return pd.DataFrame(columns=list(dict.fromkeys(titles + [NAME_COLUMN, "item_id", "group", config.key_column])))


def _map_columns(board, new_df: pd.DataFrame, config: SyncConfig) -> tuple:
    """Pair new-data columns with writable board columns of the same title."""
    titles = [c.title.strip() for c in board.columns]
    mapped, not_written = {}, []
    for name in new_df.columns:
        if name in (config.key_column, config.board_key_column) or name in config.exclude_columns:
            continue
        column = board.column_by_title(name)
        if column is None:
            not_written.append(f"{name} (not on board)")
        elif titles.count(name) > 1:
            not_written.append(f"{name} (title used by more than one board column)")
        elif column.type not in WRITABLE_TYPES:
            not_written.append(f"{name} (board column type '{column.type}')")
        else:
            mapped[name] = column
    return mapped, not_written


# ---------------------------------------------------------------------------
# Planning
# ---------------------------------------------------------------------------

def plan_sync(board, items: list, new_df: pd.DataFrame, config: SyncConfig) -> SyncPlan:
    if config.key_column not in new_df.columns:
        raise ValueError(f"New data has no '{config.key_column}' column")
    if new_df.empty:
        raise ValueError("New data has no rows -- refusing to plan a sync that would move every item")

    mapped, not_written = _map_columns(board, new_df, config)
    updates, creates, moves, skipped = [], [], [], []
    update_values, create_values = {}, []
    labels_to_create = {}

    def note_label(name, value, column):
        if config.create_missing_labels:
            label = missing_label(value, column)
            if label:
                labels_to_create.setdefault(name, set()).add(label)

    def skip(key, reason, item_id="", column="", new_value=""):
        skipped.append({"key": key, "item_id": item_id, "column": column, "new_value": new_value, "reason": reason})

    keys = new_df[config.key_column].map(lambda v: "" if is_blank(v) else str(v).strip())
    duplicated = set(keys[keys.duplicated(keep=False)]) - {""}
    for key in sorted(duplicated):
        skip(key, "key appears more than once in the new data")
    if (keys == "").any():
        skip("", f"{int((keys == '').sum())} new-data row(s) have no key")

    board_items = {}
    for item in items:
        key = item_key(item, board, config)
        if key:
            board_items.setdefault(key, []).append(item)
        else:
            skip("", "board item has no key -- left untouched", item_id=item.id)

    for key, (_, row) in zip(keys, new_df.iterrows()):
        if not key or key in duplicated:
            continue
        matches = board_items.get(key, [])

        if not matches:
            values = {}
            for name, column in mapped.items():
                payload, _, problem = encode(row[name], column, config.create_missing_labels)
                if problem:
                    skip(key, problem, column=name, new_value=row[name])
                elif payload not in (None, ""):
                    values[column.id] = payload
                    note_label(name, row[name], column)
            if config.board_key_column != NAME_COLUMN:
                values[board.column_by_title(config.board_key_column).id] = key
            create_values.append((key, values))
            creates.append({**row.to_dict(), "target_group": config.new_group})
            continue

        # An earlier run may have parked a copy in missing_group; prefer the live one.
        live = [i for i in matches if i.group_title != config.missing_group]
        candidates = matches if len(matches) == 1 else live
        if len(candidates) != 1:
            skip(key, f"key is on {len(matches)} board items", item_id=",".join(i.id for i in matches))
            continue
        item = candidates[0]
        if item.group_title == config.missing_group:
            skip(key, f"back in the new data but still in '{config.missing_group}' -- move it by hand",
                 item_id=item.id)

        for name, column in mapped.items():
            old = item.values.get(column.id, "")
            new = row[name]
            if canonical(old, column.type) == canonical(new, column.type):
                continue
            if is_blank(new) and name in config.keep_on_blank:
                skip(key, "new value is blank; board value kept", item_id=item.id, column=name, new_value=new)
                continue
            payload, shown, problem = encode(new, column, config.create_missing_labels)
            if problem:
                skip(key, problem, item_id=item.id, column=name, new_value=new)
                continue
            update_values.setdefault(item.id, {})[column.id] = payload
            note_label(name, new, column)
            updates.append({
                "item_id": item.id, "key": key, "group": item.group_title,
                "column": name, "column_id": column.id, "column_type": column.type,
                "old_value": old, "new_value": shown,
            })

    new_keys = set(keys) - {""}
    for key, matches in board_items.items():
        if key in new_keys:
            continue
        for item in matches:
            if item.group_title == config.missing_group:
                continue
            if item.group_title in config.protected_groups:
                skip(key, f"not in the new data, but '{item.group_title}' is protected", item_id=item.id)
                continue
            moves.append({
                "item_id": item.id, "key": key,
                "from_group": item.group_title, "to_group": config.missing_group,
            })

    return SyncPlan(
        updates=pd.DataFrame(updates, columns=UPDATE_FIELDS),
        creates=pd.DataFrame(creates, columns=list(new_df.columns) + ["target_group"]),
        moves=pd.DataFrame(moves, columns=MOVE_FIELDS),
        skipped=pd.DataFrame(skipped, columns=SKIP_FIELDS),
        update_values=update_values,
        create_values=create_values,
        board_items=len(items),
        mapped_columns=list(mapped),
        data_columns_not_written=not_written,
        labels_to_create={name: sorted(labels) for name, labels in labels_to_create.items()},
    )


def check_plan(plan: SyncPlan, max_move_fraction: float) -> list:
    """Reasons this plan looks wrong enough that it should not be applied."""
    problems = []
    if not plan.mapped_columns:
        problems.append("No column of the new data matches a writable board column")
    if plan.board_items and len(plan.moves) / plan.board_items > max_move_fraction:
        problems.append(
            f"{len(plan.moves)} of {plan.board_items} board items would be moved "
            f"(limit {max_move_fraction:.0%}) -- is the new data complete, and the key column right?"
        )
    return problems


# ---------------------------------------------------------------------------
# Applying
# ---------------------------------------------------------------------------

@dataclass
class ApplyResult:
    log: pd.DataFrame
    planned: int               # writes in the plan (after --limit)
    stopped: str = ""          # "", "deadline" or "daily_limit": why the run ended early

    @property
    def attempted(self) -> int:
        return len(self.log)

    @property
    def remaining(self) -> int:
        return self.planned - self.attempted

    @property
    def failed(self) -> int:
        return int((self.log["status"] == "error").sum())


def apply_plan(client, board, plan: SyncPlan, config: SyncConfig, limit: int | None = None,
               deadline: float | None = None) -> ApplyResult:
    """
    Write the plan to the board and return the log, one row per API write.

    New items go first, then moves, then cell updates, so that if the run has
    to stop early the structural changes are done and what is left is the long
    tail of updates. A failed write is logged and the rest carry on. `limit`
    caps each of the three kinds of change, for trying a plan out on a few
    items first. `deadline` is a time.monotonic() value: once it has passed no
    new write is started and the result says so. The plan is rebuilt from the
    live board next run, which picks up whatever was left.
    """
    update_ids = list(plan.update_values)[:limit]
    create_rows = plan.create_values[:limit]
    move_rows = plan.moves.to_dict("records")[:limit]

    group_ids = dict(board.groups)
    needed = ([config.new_group] if create_rows else []) + ([config.missing_group] if move_rows else [])
    for title in needed:
        if title not in group_ids:
            group_ids[title] = client.create_group(board.id, title)
            logger.info("Created group '%s'", title)

    tasks = [
        ("create", "", key,
         lambda k=key, v=values: client.create_item(
             board.id, k, group_ids[config.new_group], v, config.create_missing_labels))
        for key, values in create_rows
    ] + [
        ("move", move["item_id"], move["key"],
         lambda i=move["item_id"]: client.move_item(i, group_ids[config.missing_group]))
        for move in move_rows
    ] + [
        ("update", item_id, "",
         lambda i=item_id: client.change_column_values(
             board.id, i, plan.update_values[i], config.create_missing_labels))
        for item_id in update_ids
    ]

    key_by_item = dict(zip(plan.updates["item_id"], plan.updates["key"]))
    log, stopped = [], ""
    for n, (action, item_id, key, call) in enumerate(tasks, 1):
        if deadline is not None and time.monotonic() >= deadline:
            logger.warning("Out of time after %d of %d writes", n - 1, len(tasks))
            stopped = "deadline"
            break
        entry = {"action": action, "item_id": item_id, "key": key or key_by_item.get(item_id, ""),
                 "status": "ok", "error": ""}
        try:
            result = call()
            if action == "create":
                entry["item_id"] = result
        except MondayDailyLimitError as e:
            logger.error("Daily API limit reached after %d of %d writes", n - 1, len(tasks))
            log.append({**entry, "status": "error", "error": str(e)})
            stopped = "daily_limit"
            break
        except MondayAPIError as e:
            logger.error("%s failed for %s: %s", action, entry["key"], e)
            entry.update(status="error", error=str(e))
        log.append(entry)
        if n % 100 == 0:
            logger.info("  %d of %d writes done", n, len(tasks))

    frame = pd.DataFrame(log, columns=["action", "item_id", "key", "status", "error"])
    return ApplyResult(log=frame, planned=len(tasks), stopped=stopped)
