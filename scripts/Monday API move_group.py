# Monday API Move Group
# For any existing record, this script will move a record to a different group. (Item ID, Group Name) 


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

#DEV
BOARD_ID = "18439728684"  
MOVE_FILE = (
    r"YOUR FILEPATH"
    + f"\\DEV_monday_heal_studies_move_to_group.csv"
)

LOG_FILE = (
    r"YOUR FILEPATH"
    + f"\\DEV_monday_heal_studies_update_log_{date.today().isoformat()}.csv"
)

API_URL = "https://api.monday.com/v2"

HEADERS = {
    "Authorization": MONDAY_API_KEY,
    "Content-Type": "application/json",
    "API-Version": "2024-01",  # Pinning stable API version
}

     

def run_query(query, variables=None):
    payload = {"query": query}
    if variables:
        payload["variables"] = variables
    response = requests.post(API_URL, json=payload, headers=HEADERS)
    response.raise_for_status()
    data = response.json()
    if "errors" in data:
        raise Exception(f"GraphQL Error: {data['errors']}")
    return data

def get_board_mappings(board_id):
    """Fetches all groups and items on the board to map Names -> IDs."""
    # 1. Fetch all Groups on the board
    group_query = """
    query ($boardId: [ID!]) {
      boards(ids: $boardId) {
        groups {
          id
          title
        }
      }
    }
    """
    group_res = run_query(group_query, {"boardId": [board_id]})
    groups = group_res["data"]["boards"][0]["groups"]
    group_map = {g["title"].strip(): g["id"] for g in groups}

    # 2. Fetch all Items on the board (with cursor pagination)
    item_map = {}
    cursor = None
    
    while True:
        item_query = """
        query ($boardId: [ID!], $cursor: String) {
          boards(ids: $boardId) {
            items_page(limit: 500, cursor: $cursor) {
              cursor
              items {
                id
                name
                group {
                  id
                }
              }
            }
          }
        }
        """
        item_res = run_query(item_query, {"boardId": [board_id], "cursor": cursor})
        page_data = item_res["data"]["boards"][0]["items_page"]
        
        for item in page_data["items"]:
            item_map[item["name"].strip()] = {
                "id": item["id"],
                "current_group_id": item["group"]["id"]
            }
            
        cursor = page_data["cursor"]
        if not cursor:
            break

    return group_map, item_map

def move_item(item_id, group_id):
    """Moves a single item to the specified group_id."""
    mutation = """
    mutation ($itemId: ID!, $groupId: String!) {
      move_item_to_group(item_id: $itemId, group_id: $groupId) {
        id
      }
    }
    """
    variables = {
        "itemId": item_id,
        "groupId": group_id
    }
    return run_query(mutation, variables)

def main():
    print("Fetching board groups and items...")
    group_map, item_map = get_board_mappings(BOARD_ID)
    print(f"Loaded {len(group_map)} groups and {len(item_map)} items.\n")

    with open(MOVE_FILE, mode="r", encoding="utf-8-sig") as f:
        reader = csv.DictReader(f)
        
        for row in reader:
            item_name = row["Item ID"].strip()
            target_group_name = row["Group Name"].strip()

            # Validate Item exists
            if item_name not in item_map:
                print(f"[SKIP] Item not found on board: '{item_name}'")
                continue

            # Validate Group exists
            if target_group_name not in group_map:
                print(f"[SKIP] Group not found on board: '{target_group_name}'")
                continue

            item_id = item_map[item_name]["id"]
            current_group_id = item_map[item_name]["current_group_id"]
            target_group_id = group_map[target_group_name]

            # Skip if already in the target group (saves API rate limits)
            if current_group_id == target_group_id:
                print(f"[NO-OP] '{item_name}' is already in '{target_group_name}'")
                continue

            try:
                move_item(item_id, target_group_id)
                print(f"[MOVED] '{item_name}' -> '{target_group_name}'")
                # Small delay to respect complexity/minute rate limits on large CSVs
                time.sleep(0.2) 
            except Exception as e:
                print(f"[ERROR] Failed to move '{item_name}': {e}")

if __name__ == "__main__":
    main()





