# Monday API HEAL Studies Board Extract all Data
# Getting all the data from a board and saving to xlsx (including Group)

import csv
import requests

# --- CONFIGURATION ---
MONDAY_API_KEY = "YOUR KEY HERE"

# PRD
BOARD_ID = "1953661502"  
OUTPUT_FILE = r"FILEPATH HERE\monday_heal_studies_extract_PRD.xlsx" 

API_URL = "https://api.monday.com/v2"

headers = {
    "Authorization": MONDAY_API_KEY,
    "Content-Type": "application/json",
    "API-Version": "2024-01",  # Pinning stable API version
}

# ----------------------------------
# GraphQL request helper
# ----------------------------------

def monday_query(query):

    response = requests.post(
        API_URL,
        json={"query": query},
        headers=headers,
        timeout=60
    )

    response.raise_for_status()

    result = response.json()

    if "errors" in result:
        raise Exception(
            f"Monday API Error: {result['errors']}"
        )

    return result["data"]


# ----------------------------------
# Retrieve all board records
# ----------------------------------

def get_all_board_records(board_id):

    all_records = []

    # First page: retrieve up to 500 records
    query = f"""
    query {{
        boards(ids: {board_id}) {{
            items_page(limit: 500) {{
                cursor
                items {{
                    id
                    name
                    group {{
                        id
                        title
                    }}
                    created_at
                    updated_at
                    column_values {{
                        id
                        text
                        value
                    }}
                }}
            }}
        }}
    }}
    """

    data = monday_query(query)

    page = data["boards"][0]["items_page"]

    all_records.extend(page["items"])

    cursor = page["cursor"]

    # Retrieve additional pages
    while cursor:

        query = f"""
        query {{
            next_items_page(
                cursor: "{cursor}",
                limit: 500
            ) {{
                cursor
                items {{
                    id
                    name
                    group {{
                        id
                        title
                    }}
                    created_at
                    updated_at
                    column_values {{
                        id
                        text
                        value
                    }}
                }}
            }}
        }}
        """

        data = monday_query(query)

        page = data["next_items_page"]

        all_records.extend(page["items"])

        cursor = page["cursor"]

    return all_records


# ----------------------------------
# Execute
# ----------------------------------

records = get_all_board_records(BOARD_ID)

print(f"Total records retrieved: {len(records)}")


# ----------------------------------
# Display records with group info
# ----------------------------------

for record in records:

    print({
        "item_id": record["id"],
        "item_name": record["name"],
        "group_id": record["group"]["id"],
        "group_name": record["group"]["title"]
    })


# ----------------------------------
# Save results to JSON
# ----------------------------------

with open("monday_board_records.json", "w") as file:

    json.dump(
        records,
        file,
        indent=4
    )

print("Export completed!")


import pandas as pd

rows = []

for record in records:

    row = {
        "item_id": record["id"],
        "item_name": record["name"],
        "group_id": record["group"]["id"],
        "group_name": record["group"]["title"]
    }

    # Add board column values
    for column in record["column_values"]:
        row[column["id"]] = column["text"]

    rows.append(row)

df = pd.DataFrame(rows)

df.to_excel(OUTPUT_FILE, index=False)

