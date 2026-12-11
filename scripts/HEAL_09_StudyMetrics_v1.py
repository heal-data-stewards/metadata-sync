# /* -------------------------------------------------------------------------------- */
# /* Project: HEAL 																	*/
# /* PI: Kira Bradford																*/
# /* Program: HEAL_09_StudyMetrics													*/
# /* Programmer: Sabrina McCutchan (CDMS)												*/
# /* Date Created: 2024/06/23															*/
# /* Date Last Updated: 2025/12/11													*/
# /* Description:	This program produces a report of HDE study metrics.				*/
# /*		1. Number of NIH awards in MySQL											*/
# /*		2. Number of studies with VLMD on Platform									*/
# /*		3. Number of studies with VLMD available in HSS								*/
# /*		4. Number of studies who've submitted CDE usage								*/
# /*		5. HEAL studies by data sharing intention									*/
# /*		6. Number of studies registered 											*/
# /*		7. Number of studies submitted SLMD											*/
# /*		8. Number of studies selected repo											*/
# /*		9. Count of how many studies selected each repo								*/
# /*		10. Number of studies with data linked on Platform							*/
# /*		11. Other: MySQL entities and awards										*/
# /*																					*/
# /* Notes:  																			*/
# /*		- Metrics should be calculated using only Platform data.					*/
# /*		- In June 2024, a "6-Month Report" was generated to measure Get the Data	*/
# /*		  (GtD) progress. This contained metrics which resemble but predate the		*/
# /*		  formally agreed-upon study metrics. Thus, this program supersedes the 	*/
# /*		  previous program HEAL_6Mo_Report.do; the latter has been archived.		*/
# /*																					*/
# /* Version changes																	*/
# /*		- 2025/12/11 - added count of how many studies selected each repo (#9)		*/
# /*		- 2025/06/16 - categories from Data Dictionary Tracker monday board changed */
# /*		- 2025/04/25 - Met w/ Kathy and Hina and removed conditional exclusion of	*/
# /*		  drop if gen3_data_availability=="not_available" from registration and		*/
# /*		  SLMD completion metrics.													*/
# /*		- 2024/12/13 - Code updated after changing MySQL's progress_tracker table	*/
# /*		  to include more fields and getting specification from the Platform on how */
# /*		  they calculate metrics. See "Study Tracking in Platform and MySQL_Running */
# /*		  Agenda", section "Revised HDE Metrics, Definitions and Data Sources". 	*/
# /*		- v1 - HEAL_6Mo_Report.do, now archived. June 2024. 						*/	
# /*																					*/
# /* -------------------------------------------------------------------------------- */


# ----- Boiler Plate Code -----------------------------------------------------*/


# Import Python Modules Here
import os
import pandas as pd
from datetime import date
import subprocess
import sys
from pathlib import Path
import re
import requests
import numpy as np
import openpyxl
from openpyxl import load_workbook  
 
# ----- SET MACROS -----*/

# ----- 1. Dates ----- */
today = os.environ.get("today")

# today = date.today().strftime("%Y-%m-%d")
print(today)
# ----- 2. Filepaths ----- */
dir = Path(os.environ.get("dir"))
inp = dir / "Input"
out = dir / "Output"
log = dir / "Log"
templ = dir / "Template"

# Logging
log_path = os.path.join(log, f"HEAL_09_StudyMetrics_{today}_log.txt")
with open(log_path, 'w') as f:
    pass  # 'w' mode truncates existing file or creates new blank file
# open(f"{out}/StudyMetrics_{today}_log.txt", 'w').close() #Clears Log before running

def log_out(message):
    with open(f"{log}/HEAL_09_StudyMetrics_{today}_log.txt", 'a') as f:
        print(message, file=f)

log_out(f"HEAL_09_StudyMetrics Log Run Date: {today}")

# ----- END Boiler Plate Code -----------------------------------------------------*/
 


# HEAL_09_StudyMetrics

# guid_type hx table
log_out(f"HEAL_09_StudyMetrics")

# /* ----- 0. Prepare standard dataset for metrics report ----- */

mysql_00 = pd.read_csv(f"{out}/mysql_{today}.csv")
log_out(f"mysql_00: Using mysql_today.csv' {mysql_00.shape}")

# df = df[df["merge_awards_mds"] != 1]
mysql_01 = mysql_00[mysql_00["merge_awards_mds"].astype(str).str[0] != '1']  #now that merge_awards_mds is labeled for readability
log_out(f"mysql_01: exclude where merge_awards_mds = 1' {mysql_01.shape}")

metrics = mysql_01[mysql_01["guid_type"].isin([
    "discovery_metadata",
    "unregistered_discovery_metadata"
])]
log_out(f"metrics: keep where guid_type in (discovery_metadata,unregistered_discovery_metadata)' {metrics.shape}")

metrics.to_csv(f"{out}/metrics_{today}.csv", index=False)
log_out(f"metrics: saved to metrics_today.csv' {metrics.shape}")



# /* ----- 1. Number of HEAL Studies C5----- */
heal_studies = metrics[["hdp_id","entity_type"]].copy()
heal_studies["HEAL_studies"] = range(1, len(heal_studies)+1)

print("1. Number of HEAL Studies", heal_studies["HEAL_studies"].max())
print("\nBreakdown by entity_type")
print(heal_studies["entity_type"].value_counts())
freq_entity_type = (
    heal_studies['entity_type']
    .value_counts(dropna=False)   # include missing like SAS
    .reset_index()
)

freq_entity_type.columns = ['entity_type', 'count']

from openpyxl import load_workbook  

# Load the template (read_only=False to allow writing)  
wb = load_workbook(f"{templ}/StudyMetrics_template_v3.xlsx")  
 
# Select the worksheet to write to (e.g., "Report")  
ws = wb["Metrics"]  # Replace with your sheet name  

ws["C2"] = today

# 1. Number of HEAL Studies C5, C9, C10, C11
ws["C5"] = heal_studies["HEAL_studies"].max()

ws["C9"] = (heal_studies["entity_type"] == "Study").sum()

ws["C10"] = (heal_studies["entity_type"] == "CTN").sum()

ws["C11"] = (heal_studies["entity_type"] == "Other").sum()

wb.save(f"{out}/StudyMetrics_{today}.xlsx")


# 2. Number of studies registered B18-----
print(metrics["is_registered"].value_counts(dropna=False))

# Load the template (read_only=False to allow writing)  
wb = load_workbook(f"{out}/StudyMetrics_{today}.xlsx")  
 
# Select the worksheet to write to (e.g., "Report")  
ws = wb["Metrics"]  # Replace with your sheet name  

ws["C18"] = (metrics["is_registered"] == "registered").sum()
ws["C19"] = (metrics["is_registered"] == "not registered").sum()

wb.save(f"{out}/StudyMetrics_{today}.xlsx")




# 3. Number of studies who've submitted CDE usage C25----- */
df3 = metrics.copy()

df3["num_common_data_elements"] = pd.to_numeric(
    df3["num_common_data_elements"], errors="coerce"
)

df3 = df3[df3["num_common_data_elements"] > 0]

df3 = df3[["hdp_id","num_common_data_elements"]]
df3["cdes"] = range(1, len(df3)+1)

print("Studies reporting CDE usage:", df3["cdes"].max())

# Load the template (read_only=False to allow writing)  
wb = load_workbook(f"{out}/StudyMetrics_{today}.xlsx")  
# Select the worksheet to write to (e.g., "Report")  
ws = wb["Metrics"]  # Replace with your sheet name  
ws["C25"] = df3["cdes"].max()
wb.save(f"{out}/StudyMetrics_{today}.xlsx")



# ----- 4. Studies submitted SLMD C31, C32-----
df4 = metrics.copy()

df4["overall_percent_complete"] = pd.to_numeric(
    df4["overall_percent_complete"], errors="coerce"
)

df4["slmd"] = np.where(
    (df4["overall_percent_complete"] >= 50),
    1,
    0
)

print(df4["slmd"].value_counts(dropna=False))


# Load the template (read_only=False to allow writing)  
wb = load_workbook(f"{out}/StudyMetrics_{today}.xlsx")  
 
# Select the worksheet to write to (e.g., "Report")  
ws = wb["Metrics"]  # Replace with your sheet name  

ws["C31"] = (df4["slmd"] == 1).sum()
ws["C32"] = (df4["slmd"] == 0).sum()

wb.save(f"{out}/StudyMetrics_{today}.xlsx")



# 5. HEAL studies by data sharing intention C39:C42-----
print(metrics["gen3_data_availability"].value_counts(dropna=False))


# Load the template (read_only=False to allow writing)  
wb = load_workbook(f"{out}/StudyMetrics_{today}.xlsx")  
 
# Select the worksheet to write to (e.g., "Report")  
ws = wb["Metrics"]  # Replace with your sheet name  

ws["C39"] = metrics["gen3_data_availability"].isna().sum()
ws["C40"] = (metrics["gen3_data_availability"] == "unaccessible").sum()
ws["C41"] = (metrics["gen3_data_availability"] == "not_available").sum()
ws["C42"] = (metrics["gen3_data_availability"] == "mixed_availability").sum()

wb.save(f"{out}/StudyMetrics_{today}.xlsx")



# 6. Studies selecting repo USE repository_selected C50, C51-----
df6 = metrics.copy()

df6 = df6[df6["gen3_data_availability"] != "not_available"] #producing and sharing data


# Load the template (read_only=False to allow writing)  
wb = load_workbook(f"{out}/StudyMetrics_{today}.xlsx")  
 
# Select the worksheet to write to (e.g., "Report")  
ws = wb["Metrics"]  # Replace with your sheet name  

ws["C50"] = (df6["repository_selected"] == "Yes").sum()
ws["C51"] = (df6["repository_selected"] == "No").sum()

wb.save(f"{out}/StudyMetrics_{today}.xlsx")



# 7. Number of studies selecting each repo 7.Repository Names Worksheet -----
df8_00 = metrics.copy()

df8_01 = df8_00[df8_00["gen3_data_availability"] != "not_available"]

df8_02 = df8_01[df8_01["repository_name"].str.strip() != ""]
df8_02["repository_name"] = df8_02["repository_name"].fillna("Missing")

repo_counts = df8_02["repository_name"].value_counts()

print("\nStudies selecting each repository")
print(repo_counts)

# 2. Get the value counts and reset the index
freq_repo_counts = df8_02["repository_name"].value_counts(dropna=False).reset_index()
freq_repo_counts.columns = ["repository_name", "count"]

# 3. Calculate percentage and cumulative percentage
freq_repo_counts["percent"] = (freq_repo_counts["count"] / freq_repo_counts["count"].sum()) * 100
freq_repo_counts["cum_percent"] = freq_repo_counts["percent"].cumsum()

# 4. Round the columns to 2 decimal places
freq_repo_counts["percent"] = freq_repo_counts["percent"].round(2)
freq_repo_counts["cum_percent"] = freq_repo_counts["cum_percent"].round(2)

# 5. Create the Total row as a new DataFrame
total_row = pd.DataFrame([{
    "repository_name": "Total",
    "count": freq_repo_counts["count"].sum(),
    "percent": freq_repo_counts["percent"].sum().round(2),
    "cum_percent": None  # Left blank as cumulative total does not apply to a sum row
}])

# 6. Append the Total row to the bottom
freq_repo_counts = pd.concat([freq_repo_counts, total_row], ignore_index=True)



# Load the template (read_only=False to allow writing)  
wb = load_workbook(f"{out}/StudyMetrics_{today}.xlsx")  
 
# Select the worksheet to write to (e.g., "Report")  
ws = wb["7. Repository Names"]  # Replace with your sheet name  

start_row = 3  # Excel row number 
start_col = 1  # Excel column number 

# Extract DataFrame values as a numpy array  
# freq_entity_type.columns = ['entity_type', 'count']

df_values = freq_repo_counts.values  

# Iterate over rows and columns to write values  
for row_idx, row_data in enumerate(df_values):  
    for col_idx, value in enumerate(row_data):  
        # Calculate Excel cell coordinates (1-based)  
        excel_row = start_row + row_idx  
        excel_col = start_col + col_idx  
 
        # Write only the value (preserves formatting)  
        ws.cell(row=excel_row, column=excel_col).value = value

wb.save(f"{out}/StudyMetrics_{today}.xlsx")




# 8. Studies with VLMD on Platform C60 (And C74 on Steward Metrics)-----
df9 = metrics.copy()

df9["num_data_dictionaries"] = pd.to_numeric(
    df9["num_data_dictionaries"], errors="coerce"
)

df9 = df9[df9["num_data_dictionaries"] > 0]

df9 = df9[["hdp_id","num_data_dictionaries"]]
df9["vlmd_available_platform"] = range(1, len(df9)+1)

print("Studies with VLMD on platform:", df9["vlmd_available_platform"].max())

# Load the template (read_only=False to allow writing)  
wb = load_workbook(f"{out}/StudyMetrics_{today}.xlsx")  
# Select the worksheet to write to (e.g., "Report")  
ws = wb["Metrics"]  # Replace with your sheet name  
ws["C60"] = df9["vlmd_available_platform"].max()

ws = wb["Steward Metrics"]  # Replace with your sheet name  
ws["C74"] = df9["vlmd_available_platform"].max()

wb.save(f"{out}/StudyMetrics_{today}.xlsx")



# 9. VLMD Studies from HSS C65 (and C79 on Steward Metrics)
query = {
            "query": "*",
            "size": 0,
            "filters": [{"field": "variable_list", "operator": "size_gt", "value": 0}]
        }
response = requests.post('https://heal.renci.org/search-api/studies', json=query, timeout=(10, 30))
if response.status_code == 200:
    vlmd_hss_count = response.json().get("metadata", {}).get("total_count", 0)
    print(vlmd_hss_count)
else:
    print("Error processing the request")
    
# Load the template (read_only=False to allow writing)  
wb = load_workbook(f"{out}/StudyMetrics_{today}.xlsx")  
# Select the worksheet to write to (e.g., "Report")  
ws = wb["Metrics"]  # Replace with your sheet name  
ws["C65"] = vlmd_hss_count

ws = wb["Steward Metrics"]  # Replace with your sheet name  
ws["C79"] = vlmd_hss_count

wb.save(f"{out}/StudyMetrics_{today}.xlsx")



# 10. Studies with data linked on platform C71, C72-----
df11 = metrics.copy()

df11 = df11[df11["gen3_data_availability"] != "not_available"]

print(df11["data_linked_on_platform"].value_counts(dropna=False))


# Load the template (read_only=False to allow writing)  
wb = load_workbook(f"{out}/StudyMetrics_{today}.xlsx")  
 
# Select the worksheet to write to (e.g., "Report")  
ws = wb["Metrics"]  # Replace with your sheet name  

ws["C71"] = (df11["data_linked_on_platform"] == "Yes").sum()
ws["C72"] = (df11["data_linked_on_platform"] == "No").sum()

wb.save(f"{out}/StudyMetrics_{today}.xlsx")


# 11. Other metrics C78 C80 C82 C85:C87-----

# Use df mysql_01 (initial ingest of mysql_today.csv file)

# CTN protocols
ctn = mysql_01[mysql_01["mds_ctn_flag"] == 1]
print("Number of CTN Protocols:", len(ctn))

# MySQL studies
# read CSV with all columns as strings
studies = pd.read_csv(
    f"{out}/study_lookup_table.csv",
    sep=',',                # Semicolon delimiter
    engine='python',        # Use Python engine for complex parsing
    # quoting=3,              # QUOTE_NONE, avoids treating quotes specially
    encoding='cp1252',
    dtype=str,
    on_bad_lines='warn'   # Skip problematic lines (optional)
    )
    # replace line breaks inside cells with a space
    # and trim whitespace on all string columns
for col in studies.select_dtypes(include="object").columns:
        studies[col] = (
            studies[col]
            .str.replace(r"[\r\n]+", " ", regex=True)
            .str.strip()
        )



studies["xstudy_id"] = pd.to_numeric(studies["xstudy_id"], errors="coerce")

print("Number of MySQL studies:", studies["xstudy_id"].nunique())

# MySQL awards
# awards_00 = mysql_01[mysql_01["merge_awards_mds"].astype(str).str[0] != '2']
awards_00 = mysql_01[mysql_01["merge_awards_mds"] != "In MDS only"]
awards_01 = awards_00[awards_00["appl_id"].notna()].sort_values(by="appl_id")

# Select both columns, but only look at appl_id to find duplicates
awards_02 = awards_01[["appl_id", "entity_type","merge_awards_mds"]].drop_duplicates(subset=["appl_id"])
# awards_02.to_csv(os.path.join(out, f'metric_11_mysql_awards.csv'), index=False, quoting=1)

print("Number of MySQL awards:", len(awards_02))

# Load the template (read_only=False to allow writing)  
wb = load_workbook(f"{out}/StudyMetrics_{today}.xlsx")  
 
# Select the worksheet to write to (e.g., "Report")  
ws = wb["Metrics"]  # Replace with your sheet name  

ws["C78"] = len(ctn)
ws["C80"] = studies["xstudy_id"].nunique()
ws["C82"] = len(awards_02)


ws["C85"] = (awards_02["entity_type"] == "Study").sum()

ws["C86"] = (awards_02["entity_type"] == "CTN").sum()

ws["C87"] = (awards_02["entity_type"] == "Other").sum()


wb.save(f"{out}/StudyMetrics_{today}.xlsx")


# Continue Denominator Logic
df02_den_class = pd.read_csv(
    os.path.join(out, "df02_den_class.csv"), dtype={"appl_id": str}
)
# Register Your Study With the HEAL Data Platform (DEN_REGISTER)

merged_df_01 = pd.merge(
    df02_den_class,
    df_study_summary_00[["study_hdp_id", "study_most_recent_appl", "project_end"]],
    left_on="hdp_id",
    right_on="study_hdp_id",
    how="left",
)
# 2. Convert the 'project_end' column to datetime
merged_df_01["project_end"] = pd.to_datetime(merged_df_01["project_end"])

df03_den_register_01 = merged_df_01.drop_duplicates()
print("df02_den_class :" + str(df02_den_class.shape))
print("df_study_summary_00 :" + str(df_study_summary_00.shape))
print("df03_den_register_01 :" + str(df03_den_register_01.shape))


# Engagement Flag
engage_flags = pd.read_csv(
    os.path.join(out, "engagement_flags.csv"), dtype={"appl_id": str}
)

merged_df_02 = pd.merge(
    df03_den_register_01, 
    engage_flags[['appl_id', 'checklist_exempt_all', 'do_not_engage']], 
    on='appl_id', 
    how='left'
)
df03_den_register_02 = merged_df_02.drop_duplicates()
print("df03_den_register_01 :" + str(df03_den_register_01.shape))
print("engage_flags :" + str(engage_flags.shape))
print("df03_den_register_02 :" + str(df03_den_register_02.shape))

# NOA/FOA from mysql_00
merged_df_03 = pd.merge(
    merged_df_02, 
    mysql_00[['hdp_id', 'nih_foa_heal_lang', 'nih_noa_heal_lang','is_registered', 'res_net']], 	
    on='hdp_id', 
    how='left'
)
df03_den_register_03 = merged_df_03.drop_duplicates()
print("merged_df_02 :" + str(merged_df_02.shape))
print("mysql_00 :" + str(mysql_00.shape))
print("df03_den_register_03 :" + str(df03_den_register_03.shape))


# DEN_CLASS = 1 and do_not_engage not 1 and checklist_exempt_all not 1 and foa not 1 and noa not 1
# Exclude flag for register prior to 8/1/2022
df03_den_register_03["DEN_REG_EXCL_regpre202208"] = (
    (df03_den_register_03["DEN_CLASS"] == 1)
    & (df03_den_register_03["is_registered"] == "not registered")
    & (df03_den_register_03["project_end"] < "2022-08-01")
).astype(int)

# Exclude flag for any other criteria (than register prior to 8/1/2022)
df03_den_register_03["DEN_REG_EXCL_allelse"] = (
    (df03_den_register_03["DEN_CLASS"] == 1)
    & (df03_den_register_03["res_net"]!= "NCREW")

    &
# Include if most recent appl id and project end exist
    (
    # (df03_den_register_03["study_most_recent_appl"].isna())
    # | (df03_den_register_03["study_most_recent_appl"].str.strip() == "")
    # | (df03_den_register_03["project_end"].isna())
# Exclude if any following conditions are true
    
    # | ((df03_den_register_03["is_registered"] != "registered") & (df03_den_register_03["checklist_exempt_all"] == 1))
     ((df03_den_register_03["is_registered"] != "registered") & (df03_den_register_03["checklist_exempt_all"] == 1))
    | ((df03_den_register_03["is_registered"] != "registered") & (df03_den_register_03["do_not_engage"] == 1))
    | ((df03_den_register_03["is_registered"] != "registered") & (df03_den_register_03["nih_foa_heal_lang"] == 1))
    | ((df03_den_register_03["is_registered"] != "registered") & (df03_den_register_03["nih_noa_heal_lang"] == 1))
    | ((df03_den_register_03["is_registered"] != "registered") & (df03_den_register_03["project_num"].str[1:4] == "K99"))
    )
).astype(int)

# DEN_CLASS = 1 and do_not_engage not 1 and checklist_exempt_all not 1 and foa not 1 and noa not 1
df03_den_register_03["DEN_REGISTER"] = (
    (df03_den_register_03["DEN_CLASS"] == 1)
    & (df03_den_register_03["DEN_REG_EXCL_regpre202208"] == 0)
    & (df03_den_register_03["DEN_REG_EXCL_allelse"] == 0)
# Include if most recent appl id and project end exist
    # (
    # (df03_den_register_03["study_most_recent_appl"].notna())
    # & (df03_den_register_03["study_most_recent_appl"].str.strip() != "")
    # & (df03_den_register_03["project_end"].notna())
    # ) 
    # &
# Exclude if any following conditions are true
    # (
    # ((df03_den_register_03["checklist_exempt_all"] != 1) & (df03_den_register_03["is_registered"] == "registered"))
    # & (df03_den_register_03["do_not_engage"] != 1)
    # & (df03_den_register_03["nih_foa_heal_lang"] != 1)
    # & (df03_den_register_03["nih_noa_heal_lang"] != 1)
    # & (df03_den_register_03["project_num"].str[1:4] != "K99")
    # & ((df03_den_register_03["is_registered"] == "registered") | (df03_den_register_03["project_end"] > "08/01/2022"))
    # )
).astype(int)

# Except res_net='NCREW'
df03_den_register_04 = df03_den_register_03.copy()

df03_den_register_04["DEN_REGISTER"] = (
    (df03_den_register_04["DEN_CLASS"] == 1)
    & ((df03_den_register_04['res_net'] == "NCREW") | (df03_den_register_04['DEN_REGISTER'] ==1))
).astype(int)

print("df03_den_register_04 :" + str(df03_den_register_04.shape))

df03_den_register = df03_den_register_04.copy()

# Complete Your Study-Level Metadata (CEDAR) Form (DEN_CEDAR)
# Exclude res_net=NCREW
merged_df_04 = pd.merge(
    df03_den_register, 
    mysql_00[['hdp_id']], 	
    on='hdp_id', 
    how='left'
)
df04_den_cedar = merged_df_04.drop_duplicates()
print("df03_den_register :" + str(df03_den_register.shape))
print("mysql_00 :" + str(mysql_00.shape))
print("df04_den_cedar :" + str(df04_den_cedar.shape))

df04_den_cedar['DEN_CEDAR'] = (
    (df04_den_cedar['DEN_REGISTER'] == 1) &
    (df04_den_cedar['res_net'] != "NCREW") 
).astype(int)

print("df04_den_cedar :" + str(df04_den_cedar.shape))



# Submit Data to a HEAL Compliant Repository (DEN_SHARE)
merged_df_05 = pd.merge(
    df04_den_cedar, 
    mysql_00[['hdp_id', 'is_producing_data_not_sharing']], 	
    on='hdp_id', 
    how='left'
)
df05_den_share = merged_df_05.drop_duplicates()
print("df04_den_cedar :" + str(df04_den_cedar.shape))
print("mysql_00 :" + str(mysql_00.shape))
print("df05_den_share :" + str(df05_den_share.shape))

df05_den_share['DEN_SHARE'] = (
    (df05_den_share['DEN_CEDAR'] == 1) &
    (df05_den_share['is_producing_data_not_sharing'] != "Yes") 
).astype(int)

print("df05_den_share :" + str(df05_den_share.shape))




# Write MySQL Tables to Worksheets
wb_filepath = f"{out}/StudyMetrics_{today}.xlsx"



# Write source table to StudyMetrics Report for drill down purposes
mysql_xlsx_01 = mysql_00.drop(columns='proj_abs')

# Move 'col_C' and 'col_D' to the front
target_cols = ['compound_key','appl_id', 'hdp_id','merge_awards_mds', 'merge_reporter_awards']
cols = target_cols + [col for col in mysql_xlsx_01.columns if col not in target_cols]
mysql_xlsx_02 = mysql_xlsx_01[cols]

# order by compound_key
mysql_xlsx_03 = mysql_xlsx_02.sort_values(by='compound_key')

# Merge mysql_today with denominator validation
# Make appl_id the same type in both dataframes

# Merge
merged_mysql_den = pd.merge(
    mysql_xlsx_03,
    df05_den_share,
    on='hdp_id',
    how='left'
)

mysql_xlsx_04 = merged_mysql_den.drop_duplicates()
print("mysql_xlsx_03 :" + str(mysql_xlsx_03.shape))
print("df05_den_share :" + str(df05_den_share.shape))
print("mysql_xlsx_04 :" + str(mysql_xlsx_04.shape))





with pd.ExcelWriter(wb_filepath, engine='openpyxl', mode='a', if_sheet_exists='replace') as writer:
    # 3. Write your DataFrame directly
    mysql_xlsx_04.to_excel(writer, sheet_name=f"mysql_{today}", index=False)

with pd.ExcelWriter(wb_filepath, engine='openpyxl', mode='a', if_sheet_exists='replace') as writer:
    # 3. Write your DataFrame directly
    studies.to_excel(writer, sheet_name='study_lookup_table', index=False)

# with pd.ExcelWriter(wb_filepath, engine='openpyxl', mode='a', if_sheet_exists='replace') as writer:
#     # 3. Write your DataFrame directly
#     df05_den_share.to_excel(writer, sheet_name='Denominator_Validation', index=False)


# 1. Open the existing Excel file
wb = openpyxl.load_workbook(wb_filepath)

# 2. Select the specific worksheet
if f"mysql_{today}" in wb.sheetnames:
    ws = wb[f"mysql_{today}"]
    
    # 3. Add the autofilter to the entire data range
    ws.auto_filter.ref = ws.dimensions

    # 4. Freeze the top row (everything above row 2)
    ws.freeze_panes = 'F2'

    # 5. Save the changes back to the file
    wb.save(wb_filepath)


# Steward metrics

# Select the worksheet to write to (e.g., "Report")  
ws = wb["Steward Metrics"]  # Replace with your sheet name  

ws["C2"] = today

# 1A. Number of HEAL Studies on the HEAL Data Platform	C5, C9:C11					

ws["C5"] = mysql_xlsx_04["DEN_FULL"].sum()

ws["C9"] = (mysql_xlsx_04["DEN_CLASS_STUDY"]).sum()

ws["C10"] = (mysql_xlsx_04["DEN_CLASS_CTN"]).sum()


den_cols = ["DEN_CLASS_JCOIN", "DEN_CLASS_ICPSR", "DEN_CLASS_EXCEPT", "DEN_CLASS_OTHER", "DEN_CLASS_INTRA"]

c11 = (
    mysql_xlsx_04.assign(
        den_flag=mysql_xlsx_04[den_cols].eq(1).any(axis=1)
    )
    .groupby("hdp_id", as_index=False)
    .agg(den_count=("den_flag", "sum"))
)
ws["C11"] = c11["den_count"].sum()


# 1B. Number of HEAL Studies Requiring Steward Engagement	C17, C18					

# Exempt and has not registered on the Platform (any exclusion criteria except ended before 8/1/2022 and 'not registered')

ws["C17"] = (
    (mysql_xlsx_04["DEN_FULL"] == 1)
    & (mysql_xlsx_04["DEN_REG_EXCL_allelse"] == 1)
).sum()

# Study ended before 8/1/2022 and has not registered on The Platform and no other exclusion criteria

ws["C18"] = (
    (mysql_xlsx_04["DEN_FULL"] == 1)
    & (mysql_xlsx_04["DEN_REG_EXCL_regpre202208"] == 1)
    & (mysql_xlsx_04["DEN_REG_EXCL_allelse"] == 0)

).sum()

ws["C21"] = mysql_xlsx_04["DEN_REGISTER"].sum()



# 2. Number of studies registered on the HEAL Data Platform	C28, C29					

ws["C28"] = (
    (mysql_xlsx_04["DEN_REGISTER"] == 1)
    & (mysql_xlsx_04["is_registered_y"] == "registered")
).sum()

ws["C29"] = (
    (mysql_xlsx_04["DEN_REGISTER"] == 1)
    & (mysql_xlsx_04["is_registered_y"] == "not registered")
).sum()



# 3. Number of studies who have submitted CDE usage C36						

ws["C36"] = (
    (mysql_xlsx_04["DEN_REGISTER"] == 1)
    & (mysql_xlsx_04["num_common_data_elements"] > 0)
).sum()


# 4. Number of studies submitted SLMD	C2, C43, C46					

ws["C42"] = (
    (mysql_xlsx_04["DEN_CEDAR"] == 1)
    & (mysql_xlsx_04["overall_percent_complete"] >= 50)
).sum()

ws["C43"] = (
    (mysql_xlsx_04["DEN_CEDAR"] == 1)
    & (mysql_xlsx_04["overall_percent_complete"] < 50)
).sum()

ws["C46"] = (
    (mysql_xlsx_04["DEN_REGISTER"] == 1)
    & (mysql_xlsx_04["DEN_CEDAR"] == 0)
).sum()


# 5. HEAL studies by data sharing intention						

ws["C51"] = (
    (mysql_xlsx_04["DEN_SHARE"] == 1)
    & (mysql_xlsx_04["gen3_data_availability"].isna())
).sum()

ws["C52"] = (
    (mysql_xlsx_04["DEN_SHARE"] == 1)
    & (
        (mysql_xlsx_04["gen3_data_availability"] == "unaccessible")
        | (mysql_xlsx_04["gen3_data_availability"] == "not_available")
        | (mysql_xlsx_04["gen3_data_availability"] == "mixed_availability")
    )
).sum()


# 6. Number of studies selected repo	C59, C60					

ws["C59"] = (
    (mysql_xlsx_04["DEN_SHARE"] == 1)
    & (mysql_xlsx_04["gen3_data_availability"] != "not_available")
    & (mysql_xlsx_04["repository_selected"] == "Yes")
).sum()

ws["C60"] = (
    (mysql_xlsx_04["DEN_SHARE"] == 1)
    & (mysql_xlsx_04["gen3_data_availability"] != "not_available")
    & (mysql_xlsx_04["repository_selected"] == "No")
).sum()

# 7. Number of studies with data linked on Platform	C67, C68	
				
ws["C67"] = (
    (mysql_xlsx_04["DEN_SHARE"] == 1)
    & (mysql_xlsx_04["data_linked_on_platform"]=="Yes")
).sum()

ws["C68"] = (
    (mysql_xlsx_04["DEN_SHARE"] == 1)
    & (mysql_xlsx_04["data_linked_on_platform"]=="No")
).sum()

		
					

wb.save(f"{out}/StudyMetrics_{today}.xlsx")

# Full Processing Logic
# A3,7,16,26,28
ws = wb["Full Processing Logic"]  # Replace with your sheet name  
ws["A3"] = mysql_xlsx_04["DEN_FULL"].sum()
ws["A7"] = mysql_xlsx_04["DEN_CLASS"].sum()
ws["A16"] = mysql_xlsx_04["DEN_REGISTER"].sum()
ws["A26"] = mysql_xlsx_04["DEN_CEDAR"].sum()
ws["A28"] = mysql_xlsx_04["DEN_SHARE"].sum()

wb.save(f"{out}/StudyMetrics_{today}.xlsx")

    
# END HEAL_09_StudyMetrics


