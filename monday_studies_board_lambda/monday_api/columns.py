"""
Type-aware handling of monday.com column values.

Two jobs: decide whether a generated value really differs from what the board
shows (so "2012-09-15 00:00:00" vs "2012-09-15", or "50.0" vs "50", are not
reported as changes), and encode a generated value into the JSON shape that
column's type accepts.
"""

import re
from datetime import datetime
from decimal import Decimal, InvalidOperation

# Everything else (name, subtasks, board_relation, mirror, creation_log,
# formula, ...) is either computed by monday or curated by hand, and is never
# written.
WRITABLE_TYPES = {"text", "long_text", "numbers", "status", "dropdown", "date"}

LONG_TEXT_LIMIT = 2000

# "-" is the placeholder the studies board uses for "no value".
DASH = "-"
_BLANKS = {"", DASH, "nan", "NaN", "None", "NaT", "NULL"}

_DATE_PREFIX = re.compile(r"^\d{4}-\d{2}-\d{2}")


def _text(value) -> str:
    if value is None or value != value:  # NaN is the only value unequal to itself
        return ""
    return str(value).replace("\r\n", "\n").strip()


def is_blank(value) -> bool:
    return _text(value) in _BLANKS


def _number(s: str) -> str | None:
    try:
        d = Decimal(s.replace(",", ""))
    except InvalidOperation:
        return None
    if not d.is_finite():
        return None
    out = format(d, "f")
    return out.rstrip("0").rstrip(".") if "." in out else out


def _date(s: str) -> str | None:
    if not _DATE_PREFIX.match(s):
        return None
    try:
        return datetime.strptime(s[:10], "%Y-%m-%d").strftime("%Y-%m-%d")
    except ValueError:
        return None


def canonical(value, column_type: str) -> str:
    """Comparable form of a value; every kind of blank becomes ""."""
    if is_blank(value):
        return ""
    s = _text(value)
    if column_type == "numbers":
        return _number(s) or s
    if column_type == "date":
        return _date(s) or s
    return s


def encode(value, column, create_labels: bool = False) -> tuple:
    """
    Encode `value` for change_multiple_column_values / create_item.

    Returns (payload, shown, problem). `payload` None clears the cell; `shown`
    is the text the cell will display afterwards; a non-None `problem` means the
    value cannot be written to this column and says why.
    """
    s = _text(value)
    blank = is_blank(value)
    kind = column.type

    if kind in ("text", "long_text"):
        shown = (DASH if s == DASH else "") if blank else s
        if kind == "text":
            return shown, shown, None
        if len(shown) > LONG_TEXT_LIMIT:
            return None, None, f"longer than the {LONG_TEXT_LIMIT}-character long_text limit"
        return {"text": shown}, shown, None

    if kind in ("numbers", "date"):
        if blank:
            return None, "", None
        parsed = _number(s) if kind == "numbers" else _date(s)
        if parsed is None:
            return None, None, f"not a valid {'number' if kind == 'numbers' else 'date'}"
        return (parsed if kind == "numbers" else {"date": parsed}), parsed, None

    if kind in ("status", "dropdown"):
        label = DASH if blank else s
        if label in column.labels:
            # By id, not text: monday reads a numeric label such as "2023" as an index.
            label_id = column.labels[label]
            return ({"index": label_id} if kind == "status" else {"ids": [label_id]}), label, None
        if blank:
            return None, "", None
        if create_labels:
            return ({"label": label} if kind == "status" else {"labels": [label]}), label, None
        return None, None, "label does not exist on the board (see --create-missing-labels)"

    return None, None, f"column type '{kind}' is not writable"


def missing_label(value, column) -> str | None:
    """The status/dropdown label `encode` would ask monday to create for this value, if any."""
    if column.type not in ("status", "dropdown") or is_blank(value):
        return None
    label = _text(value)
    return None if label in column.labels else label
