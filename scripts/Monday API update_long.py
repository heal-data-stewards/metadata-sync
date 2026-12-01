# Monday API UPDATE LONG
# For any existing record, this script will update a column's value. The input file structure is 1 row per record and just needs three variables (Item ID, column_id, column_value) 
# For dates, format must be "yyyy-mm-dd".
# For columns with acceptable values (e.g. status or dropdown), the update will fail if value is not in acceptable value


import csv
import requests
import pandas as pd
import requests
import json
import time
from datetime import date
import os


# --- CONFIGURATION ---
MONDAY_API_KEY = "YOUR KEY HERE"
BOARD_ID = "18439728684"  # DEV
LONG_FILE = (
    r"C:\Users\berman\OneDrive - Research Triangle Institute\Python Environment\HEAL\Input\Monday.com\Upload"
    + f"\\DEV_monday_heal_studies_update_long.csv"
)

LOG_FILE = (
    r"C:\Users\berman\OneDrive - Research Triangle Institute\Python Environment\HEAL\Input\Monday.com\Log"
    + f"\\DEV_monday_heal_studies_update_log_{date.today().isoformat()}.csv"
)

API_URL = "https://api.monday.com/v2"

headers = {
    "Authorization": MONDAY_API_KEY,
    "Content-Type": "application/json",
    "API-Version": "2024-01",  # Pinning stable API version
}

     

# # Upload Using CSV long (item_id, column_id, value)

headers = {
    "Authorization": MONDAY_API_KEY,
    "Content-Type": "application/json"
}

# ==========================================
# READ CSV
# ==========================================

df_updates = pd.read_csv(
    LONG_FILE,
    dtype=str,
    keep_default_na=False,
    encoding="utf-8-sig"
)

print(f"Records loaded: {len(df_updates)}")

# ==========================================
# MONDAY.COM GRAPHQL MUTATION
# ==========================================

mutation = """
mutation (
    $board_id: ID!,
    $item_id: ID!,
    $column_id: String!,
    $value: String!
) {
    change_simple_column_value(
        board_id: $board_id,
        item_id: $item_id,
        column_id: $column_id,
        value: $value
    ) {
        id
        name
    }
}
"""

# ==========================================
# UPDATE MONDAY.COM ITEMS
# ==========================================

results = []

for index, row in df_updates.iterrows():

    item_id = row["Item ID"].strip()
    column_id = row["column_id"].strip()
    column_value = row["column_value"].strip()

    if not item_id or not column_id:
        print(f"Skipping row {index + 1}: Missing Item ID or column_id")
        continue

    variables = {
        "board_id": str(BOARD_ID),
        "item_id": item_id,
        "column_id": column_id,
        "value": column_value
    }

    try:
        response = requests.post(
            API_URL,
            headers=headers,
            json={
                "query": mutation,
                "variables": variables
            },
            timeout=30
        )

        response.raise_for_status()

        result = response.json()

        if "errors" in result:
            raise Exception(result["errors"])

        print(
            f"Updated Item ID: {item_id} | "
            f"Column: {column_id} | "
            f"New Value: {column_value}"
        )

        results.append({
            "Item ID": item_id,
            "column_id": column_id,
            "column_value": column_value,
            "status": "Success"
        })

        time.sleep(0.3)

    except Exception as e:

        print(f"ERROR updating {item_id}: {e}")

        results.append({
            "Item ID": item_id,
            "column_id": column_id,
            "column_value": column_value,
            "status": "Error",
            "error": str(e)
        })

# ==========================================
# SAVE RESULTS
# ==========================================

df_results = pd.DataFrame(results)

df_results.to_csv(
    LOG_FILE,
    index=False
)

print("\nUpdate Summary:")
print(df_results["status"].value_counts())


