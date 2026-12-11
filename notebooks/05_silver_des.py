# Databricks notebook source
from pyspark.sql import functions as F
from functools import reduce

season_pattern = r"^(.*?)_+(whole_year|kharif|rabi|autumn|winter|summer)_+(area|production|yield)"

def des_to_long(table_name):
    df = spark.read.table(table_name)
    df = df.withColumn("year", F.split(F.col("year").cast("string"), " - ")[0].cast("int"))
    key_cols = ["state", "district", "year"]
    metric_cols = [c for c in df.columns if c not in key_cols]
    stack_expr = f"stack({len(metric_cols)}, " + \
        ", ".join([f"'{c}', try_cast(`{c}` as double)" for c in metric_cols]) + \
        ") as (raw_metric, value)"
    return df.select(key_cols + [F.expr(stack_expr)]) \
        .withColumn("crop", F.regexp_replace(F.regexp_extract("raw_metric", season_pattern, 1), "_+$", "")) \
        .withColumn("season", F.regexp_extract("raw_metric", season_pattern, 2)) \
        .withColumn("metric_type", F.regexp_extract("raw_metric", season_pattern, 3)) \
        .filter((F.col("metric_type") != "") & F.col("value").isNotNull() & ~F.isnan("value")) \
        .drop("raw_metric")

bronze_tables = ["bronze_des", "bronze_des_kharif", "bronze_des_rabi", "bronze_des_summer", "bronze_des_aut_winter"]

df_long = reduce(lambda a, b: a.unionByName(b), [des_to_long(f"workspace.default.{t}") for t in bronze_tables]) \
    .withColumn("season", F.initcap(F.regexp_replace("season", "_", " "))) \
    .withColumn("state", F.trim(F.regexp_replace("state", r"^\d+\.\s*", ""))) \
    .withColumn("district", F.trim(F.regexp_replace("district", r"^\d+\.\s*", ""))) \
    .filter(F.col("district").isNotNull() & F.col("year").isNotNull())

df_long.write.format("delta").mode("overwrite").option("overwriteSchema", "true") \
    .saveAsTable("workspace.default.silver_des")

spark.read.table("workspace.default.silver_des").groupBy("season").agg(
    F.count("*").alias("rows"), F.countDistinct("crop").alias("crops"),
    F.min("year").alias("from"), F.max("year").alias("to")
).orderBy("season").show()