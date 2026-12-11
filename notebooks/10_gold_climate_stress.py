# Databricks notebook source
from pyspark.sql import functions as F
from pyspark.sql.window import Window

monsoon_seasons = ["Kharif", "Autumn", "Winter"]
icrisat_kharif_crops = ["rice", "maize", "kharif_sorghum", "pearl_millet", "finger_millet",
                        "groundnut", "soyabean", "cotton", "pigeonpea"]

w = spark.read.table("workspace.default.silver_weather") \
    .withColumn("state", F.initcap(F.trim("state"))) \
    .withColumn("district", F.initcap(F.trim("district"))) \
    .groupBy("state", "district", "year") \
    .agg(F.avg("monsoon_rainfall_mm").alias("monsoon_rainfall_mm"), F.first("source").alias("weather_source"))
wd = Window.partitionBy("state", "district")
w = w.withColumn("rain_mean", F.avg("monsoon_rainfall_mm").over(wd)) \
     .withColumn("rain_anomaly_pct", F.round((F.col("monsoon_rainfall_mm") - F.col("rain_mean")) / F.col("rain_mean") * 100, 1)) \
     .withColumn("rain_category",
         F.when(F.col("rain_anomaly_pct") >= 60, "Large Excess")
          .when(F.col("rain_anomaly_pct") >= 20, "Excess")
          .when(F.col("rain_anomaly_pct") > -20, "Normal")
          .when(F.col("rain_anomaly_pct") > -60, "Deficient")
          .otherwise("Large Deficient")) \
     .withColumn("rain_order",
         F.when(F.col("rain_category") == "Large Deficient", 1).when(F.col("rain_category") == "Deficient", 2)
          .when(F.col("rain_category") == "Normal", 3).when(F.col("rain_category") == "Excess", 4).otherwise(5)) \
     .drop("rain_mean")

y = spark.read.table("workspace.default.gold_yield_trends") \
    .filter((F.col("yield_kg_ha") > 0) & ((F.col("source") == "ICRISAT") | F.col("season").isin(monsoon_seasons)))
wy = Window.partitionBy("state", "district", "crop", "source", "season").orderBy("year").rowsBetween(-5, -1)
y = y.withColumn("yield_baseline", F.avg("yield_kg_ha").over(wy)) \
     .filter(F.col("yield_baseline").isNotNull()) \
     .withColumn("yield_anomaly_pct", F.round((F.col("yield_kg_ha") - F.col("yield_baseline")) / F.col("yield_baseline") * 100, 1))

stress = y.join(w, ["state", "district", "year"], "inner") \
    .withColumn("is_kharif", F.col("season").isin(monsoon_seasons) |
                ((F.col("source") == "ICRISAT") & F.col("crop").isin(icrisat_kharif_crops))) \
    .withColumn("climate_stress_flag",
                F.col("rain_category").isin("Deficient", "Large Deficient") & (F.col("yield_anomaly_pct") < -10))

stress.write.format("delta").mode("overwrite").option("overwriteSchema", "true") \
    .saveAsTable("workspace.default.gold_climate_stress")

s = spark.read.table("workspace.default.gold_climate_stress").filter("is_kharif")
s.groupBy("source", "season").agg(F.count("*").alias("rows"), F.min("year").alias("from"), F.max("year").alias("to")).show()
s.groupBy("rain_category").agg(
    F.count("*").alias("rows"),
    F.percentile_approx("yield_anomaly_pct", 0.5).alias("median_yield_anomaly_pct")
).orderBy("median_yield_anomaly_pct").show()

missing = y.select("state", "district").distinct().join(w.select("state", "district").distinct(), ["state", "district"], "left_anti").count()
print(f"Yield districts with no weather data: {missing}")