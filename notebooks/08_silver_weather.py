# Databricks notebook source
from pyspark.sql import functions as F

df_silver_weather = spark.read.table("workspace.default.bronze_weather_openmeteo") \
    .unionByName(spark.read.table("workspace.default.bronze_weather_nasa"))

df_silver_weather.write.format("delta").mode("overwrite").option("overwriteSchema", "true") \
    .saveAsTable("workspace.default.silver_weather")

print(f"silver_weather rows: {df_silver_weather.count()}")
df_silver_weather.groupBy("source").agg(
    F.countDistinct("state", "district").alias("districts"),
    F.count("*").alias("rows")
).show()