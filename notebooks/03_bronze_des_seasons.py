# Databricks notebook source
# MAGIC %pip install lxml
# MAGIC

# COMMAND ----------

import pandas as pd, re, os

folder = "/Volumes/workspace/default/raw_data/"

def flatten_col(col_tuple):
    parts, seen = [], set()
    for part in col_tuple:
        if part not in seen:
            parts.append(part)
            seen.add(part)
    combined = re.sub(r'[\s\(\)/,;{}=\n\t]+', '_', '_'.join(parts))
    return combined.strip('_').lower()

def load_season(prefix, table):
    files = sorted(f for f in os.listdir(folder) if f.startswith(prefix))
    parts = []
    for f in files:
        t = pd.read_html(os.path.join(folder, f))[0]
        t.columns = [flatten_col(c) for c in t.columns]
        parts.append(t)
    df = pd.concat(parts, ignore_index=True, sort=False)
    key_cols = ["state", "district", "year"]
    for c in df.columns:
        if c not in key_cols:
            df[c] = pd.to_numeric(df[c], errors="coerce")
    df = df.drop_duplicates(subset=key_cols)
    spark.createDataFrame(df).write.format("delta").mode("overwrite") \
        .option("overwriteSchema", "true").saveAsTable(f"workspace.default.{table}")
    print(f"{table}: {len(files)} files, {len(df)} rows, {df.shape[1]} columns")

for prefix, table in [("des_kharif_", "bronze_des_kharif"),
                      ("des_rabi_", "bronze_des_rabi"),
                      ("des_summer_", "bronze_des_summer"),
                      ("des_aut_winter_", "bronze_des_aut_winter")]:
    load_season(prefix, table)