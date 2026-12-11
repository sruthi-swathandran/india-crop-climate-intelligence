# Databricks notebook source
import os

path = "/Volumes/workspace/default/raw_data/"
files = dbutils.fs.ls(path)
for f in files:
    print(f.name, f.size)

# COMMAND ----------

# Bronze Layer - ICRISAT Raw Ingestion
import pandas as pd
from pyspark.sql import SparkSession

# Read ICRISAT CSV
icrisat_path = "/Volumes/workspace/default/raw_data/ICRISAT-District Level Data.csv"

df_icrisat = spark.read \
    .option("header", "true") \
    .option("inferSchema", "true") \
    .csv(icrisat_path)

# Quick check
print("Shape:", df_icrisat.count(), "rows x", len(df_icrisat.columns), "columns")
print("Year range:", df_icrisat.agg({"Year": "min"}).collect()[0][0], "to", df_icrisat.agg({"Year": "max"}).collect()[0][0])
df_icrisat.printSchema()

# COMMAND ----------

import re

def clean_col_name(col):
    # Replace spaces, parentheses, slashes with underscores
    col = re.sub(r'[\s\(\)/,;{}=\n\t]+', '_', col)
    # Remove trailing underscores
    col = col.strip('_')
    return col.lower()

# Rename all columns
df_icrisat_clean = df_icrisat.toDF(*[clean_col_name(c) for c in df_icrisat.columns])

# Verify
print("Sample column names:")
print(df_icrisat_clean.columns[:10])

# Now write to Delta
df_icrisat_clean.write \
    .format("delta") \
    .mode("overwrite") \
    .saveAsTable("workspace.default.bronze_icrisat")

print("Bronze ICRISAT table written successfully.")

# COMMAND ----------

# Verify the table
df_check = spark.read.table("workspace.default.bronze_icrisat")
print("Rows:", df_check.count())
print("Columns:", len(df_check.columns))
df_check.show(3)