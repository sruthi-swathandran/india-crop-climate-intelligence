# Databricks notebook source
from pyspark.sql import functions as F
import os

print("=== 1. Files uploaded to raw_data ===")
files = os.listdir("/Volumes/workspace/default/raw_data/")
for p in ["des_kharif_", "des_rabi_", "des_summer_", "des_aut_winter_"]:
    print(f"  {p:18} {sum(f.startswith(p) for f in files)} files (expect 6)")

print("\n=== 2. Bronze season tables ===")
tables = [r.tableName for r in spark.sql("SHOW TABLES IN workspace.default").collect()]
for t in ["bronze_des_kharif", "bronze_des_rabi", "bronze_des_summer", "bronze_des_aut_winter"]:
    print(f"  {t:24} {'exists' if t in tables else 'MISSING'}")

print("\n=== 3. Seasons in silver_des (expect 6 once complete) ===")
spark.read.table("workspace.default.silver_des").groupBy("season").count().orderBy("season").show()

print("=== 4. Seasons in gold_yield_trends ===")
spark.read.table("workspace.default.gold_yield_trends").groupBy("source", "season").count().orderBy("source", "season").show()

print("=== 5. gold_climate_stress ===")
cs = spark.read.table("workspace.default.gold_climate_stress")
print("  has season column:", "season" in cs.columns)
cs.filter("is_kharif").groupBy("source").agg(F.min("year").alias("from"), F.max("year").alias("to")).show()