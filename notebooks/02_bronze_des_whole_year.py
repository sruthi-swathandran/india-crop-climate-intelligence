# Databricks notebook source
# MAGIC %pip install lxml

# COMMAND ----------

import pandas as pd
import re

# Read directly from volume path using pandas
des_path = "/Volumes/workspace/default/raw_data/horizontal_crop_vertical_year_report (4).xls"

# pandas can read directly from Databricks volume paths
tables = pd.read_html(des_path)
df_des_pd = tables[0]

print("Shape:", df_des_pd.shape)
print("Top-level columns sample:", list(df_des_pd.columns[:6]))

# COMMAND ----------

import re

# Flatten multi-level column headers
def flatten_col(col_tuple):
    # col_tuple is like ('Banana', 'Whole Year', 'Area (Hectare)')
    # Skip duplicate values in the tuple (State/State/State)
    parts = []
    seen = set()
    for part in col_tuple:
        if part not in seen:
            parts.append(part)
            seen.add(part)
    combined = '_'.join(parts)
    # Clean invalid characters
    combined = re.sub(r'[\s\(\)/,;{}=\n\t]+', '_', combined)
    combined = combined.strip('_').lower()
    return combined

# Apply to all columns
new_cols = [flatten_col(c) for c in df_des_pd.columns]
df_des_pd.columns = new_cols

print("Sample flattened columns:", new_cols[:8])
print("Shape:", df_des_pd.shape)

# Convert to Spark DataFrame
df_des = spark.createDataFrame(df_des_pd)

# Write Bronze Delta table
df_des.write \
    .format("delta") \
    .mode("overwrite") \
    .saveAsTable("workspace.default.bronze_des")

print("Bronze DES table written successfully.")

# COMMAND ----------

df_check = spark.read.table("workspace.default.bronze_des")
print("Rows:", df_check.count())
print("Columns:", len(df_check.columns))
print("Year sample:")
df_check.select("year").distinct().orderBy("year").show(10, truncate=False)