# Monday API Column IDs

# Upload data from CSV file to Monday.com

import csv
import requests
import pandas as pd
import requests
import json
import time
from datetime import date
import os


# --- CONFIGURATION ---
MONDAY_API_KEY = "ENTER YOUR KEY"

# PROD
BOARD_ID = "1953661502"  

COLUMNS_FILE = (
    r"C:\Users\berman\OneDrive - Research Triangle Institute\Python Environment\HEAL\Input\Monday.com"
    + f"\\PROD_monday_heal_studies_columns.csv"
)

VALUES_FILE = (
    r"C:\Users\berman\OneDrive - Research Triangle Institute\Python Environment\HEAL\Input\Monday.com"
    + f"\\PROD_monday_heal_studies_accept_values.csv"
)


API_URL = "https://api.monday.com/v2"

headers = {
    "Authorization": MONDAY_API_KEY,
    "Content-Type": "application/json",
    "API-Version": "2024-01",  # Pinning stable API version
}


# Get Columns

query = """
query ($board_id: [ID!]) {
    boards(ids: $board_id) {
        columns {
            id
            title
            type
        }
    }
}
"""

response = requests.post(
    "https://api.monday.com/v2",
    headers=headers,
    json={
        "query": query,
        "variables": {
            "board_id": [str(BOARD_ID)]
        }
    },
    timeout=30
)

response.raise_for_status()
result = response.json()

if result.get("errors"):
    raise Exception(result["errors"])

columns = result["data"]["boards"][0]["columns"]

df_columns = pd.DataFrame(columns)
print(df_columns.to_string(index=False))
df_columns.to_csv(COLUMNS_FILE, index=False)


# Get Acceptable Values

# -----------------------------
# Retrieve board columns
# -----------------------------
def get_board_columns(board_id):

    query = """
    query ($board_id: [ID!]) {
        boards(ids: $board_id) {
            id
            name
            columns {
                id
                title
                type
                settings_str
            }
        }
    }
    """

    variables = {
        "board_id": [str(board_id)]
    }

    response = requests.post(
        API_URL,
        headers=headers,
        json={
            "query": query,
            "variables": variables
        }
    )

    response.raise_for_status()

    result = response.json()

    if "errors" in result:
        raise Exception(result["errors"])

    boards = result["data"]["boards"]

    if not boards:
        raise Exception("Board not found or inaccessible.")

    return boards[0]


# -----------------------------
# Extract acceptable values
# -----------------------------
def extract_column_values(board):

    results = []

    for column in board["columns"]:

        column_type = column["type"]

        # Only Status and Dropdown columns
        if column_type not in ["status", "dropdown"]:
            continue

        settings = json.loads(
            column.get("settings_str") or "{}"
        )

        values = []

        if column_type == "status":

            labels = settings.get("labels", {})

            if isinstance(labels, dict):
                values = [
                    label
                    for label in labels.values()
                    if label
                ]

        elif column_type == "dropdown":

            labels = settings.get("labels", [])

            if isinstance(labels, list):
                values = [
                    label.get("name")
                    for label in labels
                    if isinstance(label, dict)
                    and label.get("name")
                ]

        results.append({
            "column_id": column["id"],
            "column_name": column["title"],
            "column_type": column_type,
            "acceptable_values": values
        })

    return results


# -----------------------------
# Display results
# -----------------------------
def display_results(results):

    for column in results:

        print("\n--------------------------------")
        print("Column Name:", column["column_name"])
        print("Column ID:", column["column_id"])
        print("Column Type:", column["column_type"])
        print("Acceptable Values:")

        for value in column["acceptable_values"]:
            print("  -", value)


# -----------------------------
# Export results to CSV
# -----------------------------
def export_csv(results, filename=VALUES_FILE):

    with open(filename, "w", newline="", encoding="utf-8") as file:

        writer = csv.DictWriter(
            file,
            fieldnames=[
                "column_id",
                "column_name",
                "column_type",
                "acceptable_values"
            ]
        )

        writer.writeheader()

        for column in results:

            row = column.copy()

            row["acceptable_values"] = ", ".join(
                row["acceptable_values"]
            )

            writer.writerow(row)

    print(f"\nExported results to {filename}")


# -----------------------------
# Main
# -----------------------------
if __name__ == "__main__":

    board = get_board_columns(BOARD_ID)

    print("Board:", board["name"])

    results = extract_column_values(board)

    display_results(results)

    export_csv(results)
