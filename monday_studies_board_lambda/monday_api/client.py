"""
Minimal monday.com GraphQL client, shared by the Lambdas and local scripts.

Only the operations a board sync needs: read a board's structure and items,
create a group or item, change column values, and move an item between groups.
There is deliberately no delete operation.

Authentication: pass a token, or set MONDAY_API_TOKEN. The token is never
logged.

Retries
-------
Rate-limit responses (complexity budget, minute limit, concurrency, locked
board) mean monday did not run the request, so every operation is retried after
the wait monday asks for. Network errors and 5xx responses are ambiguous -- the
request may have run -- so those are only retried for operations that are safe
to repeat. create_item and create_group are not, since a blind retry could
create a duplicate.
"""

import json
import logging
import os
import time
from dataclasses import dataclass, field

import requests

logger = logging.getLogger(__name__)

API_URL = "https://api.monday.com/v2"
API_VERSION = "2026-10"
PAGE_SIZE = 500

_RATE_LIMIT_MARKERS = (
    "complexity", "rate limit", "ratelimit", "rate_limit", "concurrency", "currently locked",
)


class MondayAPIError(Exception):
    """monday.com rejected a request, or it could not be completed."""

    def __init__(self, message: str, codes: tuple = ()):
        super().__init__(message)
        self.codes = codes


class MondayDailyLimitError(MondayAPIError):
    """The account's daily API call limit is used up; retrying today is pointless."""


@dataclass
class Column:
    id: str
    title: str
    type: str
    labels: dict = field(default_factory=dict)  # status/dropdown: label text -> label id


@dataclass
class Board:
    id: str
    name: str
    groups: dict  # group title -> group id
    columns: list  # list[Column]

    def column_by_title(self, title: str) -> Column | None:
        return next((c for c in self.columns if c.title.strip() == title), None)


@dataclass
class Item:
    id: str
    name: str
    group_id: str
    group_title: str
    values: dict  # column id -> displayed text


def _parse_labels(settings) -> dict:
    labels = (settings or {}).get("labels") or []
    return {
        str(label["label"]).strip(): label["id"]
        for label in labels
        if label.get("label") not in (None, "") and not label.get("is_deactivated")
    }


def _parse_item(raw: dict) -> Item:
    return Item(
        id=str(raw["id"]),
        name=raw["name"],
        group_id=raw["group"]["id"],
        group_title=raw["group"]["title"],
        values={v["id"]: v["text"] or "" for v in raw.get("column_values", [])},
    )


class MondayClient:
    def __init__(
        self,
        token: str | None = None,
        api_version: str = API_VERSION,
        session=None,
        timeout: int = 60,
        max_retries: int = 5,
        sleep=time.sleep,
    ):
        token = token or os.getenv("MONDAY_API_TOKEN")
        if not token:
            raise MondayAPIError("No monday.com API token: set MONDAY_API_TOKEN")
        self._headers = {
            "Authorization": token,
            "Content-Type": "application/json",
            "API-Version": api_version,
        }
        self._session = session or requests.Session()
        self._timeout = timeout
        self._max_retries = max_retries
        self._sleep = sleep

    # -----------------------------------------------------------------------
    # Transport
    # -----------------------------------------------------------------------

    def execute(self, query: str, variables: dict | None = None, safe_to_repeat: bool = True) -> dict:
        """Run one GraphQL request and return its "data" object."""
        for attempt in range(self._max_retries + 1):
            last = attempt == self._max_retries
            backoff = min(2 ** attempt, 60)
            try:
                resp = self._session.post(
                    API_URL,
                    headers=self._headers,
                    json={"query": query, "variables": variables or {}},
                    timeout=self._timeout,
                )
            except requests.exceptions.RequestException as e:
                if not safe_to_repeat or last:
                    raise MondayAPIError(f"Request to monday.com failed: {e}") from e
                self._wait(backoff, f"network error: {e}")
                continue

            try:
                body = resp.json()
            except ValueError:
                body = {}

            errors = body.get("errors") or []
            if not errors and body.get("error_code"):
                errors = [{"message": body.get("error_message"), "extensions": {"code": body["error_code"]}}]
            codes = tuple(str((e.get("extensions") or {}).get("code", "")) for e in errors)
            message = "; ".join(str(e.get("message")) for e in errors) or f"HTTP {resp.status_code}"

            if any("daily" in c.lower() for c in codes):
                raise MondayDailyLimitError(message, codes)

            described = f"{message} {' '.join(codes)}".lower()
            rate_limited = resp.status_code in (423, 429) or any(m in described for m in _RATE_LIMIT_MARKERS)
            if rate_limited and not last:
                self._wait(self._retry_after(resp, errors) or backoff, message)
                continue

            server_error = resp.status_code >= 500 or "INTERNAL_SERVER_ERROR" in codes
            if server_error and safe_to_repeat and not last:
                self._wait(backoff, message)
                continue

            if errors or resp.status_code >= 400 or "data" not in body:
                raise MondayAPIError(message, codes)
            return body["data"]

        raise MondayAPIError("monday.com request failed after retries")

    @staticmethod
    def _retry_after(resp, errors: list) -> float | None:
        for e in errors:
            seconds = (e.get("extensions") or {}).get("retry_in_seconds")
            if seconds:
                return float(seconds)
        header = resp.headers.get("Retry-After")
        return float(header) if header and header.isdigit() else None

    def _wait(self, seconds: float, reason: str) -> None:
        logger.warning("monday.com: retrying in %.0fs (%s)", seconds, reason)
        self._sleep(seconds)

    # -----------------------------------------------------------------------
    # Reads
    # -----------------------------------------------------------------------

    def get_board(self, board_id: str) -> Board:
        data = self.execute(
            """
            query ($ids: [ID!]) {
              boards(ids: $ids) {
                id name
                groups { id title }
                columns { id title type settings }
              }
            }
            """,
            {"ids": [str(board_id)]},
        )
        if not data["boards"]:
            raise MondayAPIError(f"Board {board_id} not found, or this token cannot see it")
        raw = data["boards"][0]

        groups = {}
        for g in raw["groups"]:
            groups.setdefault(g["title"].strip(), g["id"])

        columns = [
            Column(
                id=c["id"],
                title=c["title"],
                type=c["type"],
                labels=_parse_labels(c.get("settings")) if c["type"] in ("status", "dropdown") else {},
            )
            for c in raw["columns"]
        ]
        return Board(id=str(raw["id"]), name=raw["name"], groups=groups, columns=columns)

    def get_items(self, board_id: str, column_ids: list | None = None) -> list:
        """Every top-level item on the board, following monday's cursor pagination."""
        fields = "cursor items { id name group { id title } column_values(ids: $columns) { id text } }"
        data = self.execute(
            f"""
            query ($ids: [ID!], $limit: Int!, $columns: [String!]) {{
              boards(ids: $ids) {{ items_page(limit: $limit) {{ {fields} }} }}
            }}
            """,
            {"ids": [str(board_id)], "limit": PAGE_SIZE, "columns": column_ids},
        )
        page = data["boards"][0]["items_page"]
        items = [_parse_item(i) for i in page["items"]]

        while page["cursor"]:
            data = self.execute(
                f"""
                query ($cursor: String!, $limit: Int!, $columns: [String!]) {{
                  next_items_page(cursor: $cursor, limit: $limit) {{ {fields} }}
                }}
                """,
                {"cursor": page["cursor"], "limit": PAGE_SIZE, "columns": column_ids},
            )
            page = data["next_items_page"]
            items.extend(_parse_item(i) for i in page["items"])
        return items

    # -----------------------------------------------------------------------
    # Writes
    # -----------------------------------------------------------------------

    def create_group(self, board_id: str, title: str) -> str:
        data = self.execute(
            """
            mutation ($board: ID!, $name: String!) {
              create_group(board_id: $board, group_name: $name) { id }
            }
            """,
            {"board": str(board_id), "name": title},
            safe_to_repeat=False,
        )
        return data["create_group"]["id"]

    def create_item(
        self, board_id: str, name: str, group_id: str, values: dict, create_labels: bool = False
    ) -> str:
        data = self.execute(
            """
            mutation ($board: ID!, $group: String!, $name: String!, $values: JSON!, $labels: Boolean!) {
              create_item(board_id: $board, group_id: $group, item_name: $name,
                          column_values: $values, create_labels_if_missing: $labels) { id }
            }
            """,
            {
                "board": str(board_id), "group": group_id, "name": name,
                "values": json.dumps(values), "labels": create_labels,
            },
            safe_to_repeat=False,
        )
        return str(data["create_item"]["id"])

    def change_column_values(
        self, board_id: str, item_id: str, values: dict, create_labels: bool = False
    ) -> None:
        self.execute(
            """
            mutation ($board: ID!, $item: ID!, $values: JSON!, $labels: Boolean!) {
              change_multiple_column_values(board_id: $board, item_id: $item,
                          column_values: $values, create_labels_if_missing: $labels) { id }
            }
            """,
            {
                "board": str(board_id), "item": str(item_id),
                "values": json.dumps(values), "labels": create_labels,
            },
        )

    def move_item(self, item_id: str, group_id: str) -> None:
        self.execute(
            """
            mutation ($item: ID!, $group: String!) {
              move_item_to_group(item_id: $item, group_id: $group) { id }
            }
            """,
            {"item": str(item_id), "group": group_id},
        )
