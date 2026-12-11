# Databricks notebook source
from pyspark.sql import functions as F

icrisat = spark.read.table("workspace.default.silver_icrisat").select(
    F.col("state_name").alias("state"), F.col("dist_name").alias("district"),
    "year", "crop", "metric_type", "value"
).withColumn("source", F.lit("ICRISAT")).withColumn("season", F.lit("Annual"))

des = spark.read.table("workspace.default.silver_des").select(
    "state", "district", "year", "crop", "metric_type", "value", "season"
).withColumn("source", F.lit("DES"))

gold = icrisat.unionByName(des) \
    .withColumn("state", F.initcap(F.trim("state"))) \
    .withColumn("district", F.initcap(F.trim("district"))) \
    .groupBy("state", "district", "year", "crop", "source", "season") \
    .pivot("metric_type", ["area", "production", "yield"]).agg(F.first("value"))

is_icrisat = F.col("source") == "ICRISAT"
gold = gold \
    .withColumn("area_ha",      F.when(is_icrisat, F.col("area") * 1000).otherwise(F.col("area"))) \
    .withColumn("production_t", F.when(is_icrisat, F.col("production") * 1000).otherwise(F.col("production"))) \
    .withColumn("yield_kg_ha",  F.when(is_icrisat, F.col("yield")).otherwise(F.col("yield") * 1000)) \
    .drop("area", "production", "yield") \
    .filter(F.col("area_ha").isNotNull() | F.col("production_t").isNotNull() | F.col("yield_kg_ha").isNotNull()) \
    .withColumn("decade", (F.floor(F.col("year") / 10) * 10).cast("int")) \
    .withColumn("district_key", F.concat_ws(" | ", "state", "district"))

gold.write.format("delta").mode("overwrite").option("overwriteSchema", "true") \
    .saveAsTable("workspace.default.gold_yield_trends")

g = spark.read.table("workspace.default.gold_yield_trends")
g.groupBy("source", "season").agg(
    F.count("*").alias("rows"), F.min("year").alias("from"), F.max("year").alias("to")
).orderBy("source", "season").show()

print("Validation: ICRISAT vs DES Kharif rice, same district + same year (1997-2019)")
r = g.filter((F.col("crop") == "rice") & F.col("year").between(1997, 2019) & (F.col("yield_kg_ha") > 0))
i = r.filter("source = 'ICRISAT'").select("state", "district", "year", F.col("yield_kg_ha").alias("icrisat"))
d = r.filter("source = 'DES' AND season = 'Kharif'").select("state", "district", "year", F.col("yield_kg_ha").alias("des_kharif"))
i.join(d, ["state", "district", "year"]).agg(
    F.count("*").alias("matched_rows"),
    F.round(F.percentile_approx("icrisat", 0.5), 0).alias("icrisat_median"),
    F.round(F.percentile_approx("des_kharif", 0.5), 0).alias("des_kharif_median"),
    F.round(F.percentile_approx(F.try_divide(F.col("des_kharif"), F.col("icrisat")), 0.5), 2).alias("ratio")
).show()