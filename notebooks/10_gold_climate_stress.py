# Databricks notebook source
from pyspark.sql import functions as F
from pyspark.sql.window import Window

monsoon_seasons = ["Kharif", "Autumn", "Winter"]
icrisat_kharif_crops = ["rice", "maize", "kharif_sorghum", "pearl_millet", "finger_millet",
                        "groundnut", "soyabean", "cotton", "pigeonpea"]
MIN_BASELINE_YEARS = 3   # prior years with data required inside the 5-year window

# ---------------------------------------------------------------------------
# Weather: one source per district.
# Open-Meteo and NASA POWER differ in level by up to ~40%, so a district's
# series must come from a single source or the anomaly picks up the switch.
# Eight districts were fetched under two spellings ("Kanpur Nagar" and
# "Kanpur nagar") that initcap merges, one from each source. Keep the source
# with more years; on a tie prefer Open-Meteo (finer grid).
# ---------------------------------------------------------------------------
ws = spark.read.table("workspace.default.silver_weather") \
    .withColumn("state", F.initcap(F.trim("state"))) \
    .withColumn("district", F.initcap(F.trim("district")))

src_rank = ws.groupBy("state", "district", "source").agg(F.countDistinct("year").alias("years")) \
    .withColumn("pref", F.when(F.col("source") == "NASA_POWER", 2).otherwise(1)) \
    .withColumn("rk", F.row_number().over(
        Window.partitionBy("state", "district").orderBy(F.desc("years"), "pref"))) \
    .filter("rk = 1").select("state", "district", "source")
n_two = ws.select("state", "district", "source").distinct() \
    .groupBy("state", "district").count().filter("count > 1").count()
print(f"Districts fetched from both weather sources: {n_two} (one source kept for each)")

w = ws.join(src_rank, ["state", "district", "source"]) \
    .groupBy("state", "district", "year") \
    .agg(F.avg("monsoon_rainfall_mm").alias("monsoon_rainfall_mm"),
         F.first("source").alias("weather_source"))

check = w.groupBy("state", "district").agg(F.countDistinct("weather_source").alias("n")).filter("n > 1").count()
if check:
    raise ValueError(f"{check} districts still mix two weather sources")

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

# ---------------------------------------------------------------------------
# Yield baseline: mean of the previous five CALENDAR years.
# rangeBetween works on the year value; rowsBetween counted rows, so a series
# with gaps reached back further than five years (44% of series have gaps).
# Rows with fewer than MIN_BASELINE_YEARS prior years are dropped rather than
# compared against a one- or two-year "baseline".
# ---------------------------------------------------------------------------
y = spark.read.table("workspace.default.gold_yield_trends") \
    .filter((F.col("yield_kg_ha") > 0) & ((F.col("source") == "ICRISAT") | F.col("season").isin(monsoon_seasons)))
wy = Window.partitionBy("state", "district", "crop", "source", "season") \
           .orderBy(F.col("year").cast("long")).rangeBetween(-5, -1)
y = y.withColumn("yield_baseline", F.avg("yield_kg_ha").over(wy)) \
     .withColumn("baseline_n", F.count("yield_kg_ha").over(wy))
n_all = y.filter(F.col("yield_baseline").isNotNull()).count()
y = y.filter(F.col("baseline_n") >= MIN_BASELINE_YEARS) \
     .withColumn("yield_anomaly_pct", F.round((F.col("yield_kg_ha") - F.col("yield_baseline")) / F.col("yield_baseline") * 100, 1))
print(f"Rows with any baseline: {n_all:,}; dropped for fewer than {MIN_BASELINE_YEARS} prior years: {n_all - y.count():,}")

stress = y.join(w, ["state", "district", "year"], "inner") \
    .withColumn("is_kharif", F.col("season").isin(monsoon_seasons) |
                ((F.col("source") == "ICRISAT") & F.col("crop").isin(icrisat_kharif_crops))) \
    .withColumn("climate_stress_flag",
                F.col("rain_category").isin("Deficient", "Large Deficient") & (F.col("yield_anomaly_pct") < -10))

stress.write.format("delta").mode("overwrite").option("overwriteSchema", "true") \
    .saveAsTable("workspace.default.gold_climate_stress")

missing = y.select("state", "district").distinct().join(w.select("state", "district").distinct(), ["state", "district"], "left_anti").count()
print(f"Yield districts with no weather data: {missing}")

# COMMAND ----------

# Summary tables. Printed as CSV so they can be committed to results/ in the
# repository: every number the README quotes from this notebook comes from here.
s = spark.read.table("workspace.default.gold_climate_stress").filter("is_kharif")

def emit(name, sdf):
    print(f"===== results/{name} =====")
    print(sdf.toPandas().to_csv(index=False))

by_cat = s.groupBy("rain_order", "rain_category").agg(
    F.count("*").alias("rows"),
    F.round(F.percentile_approx("yield_anomaly_pct", 0.5, 100000), 1).alias("median_yield_anomaly_pct"),
    F.round(F.avg(F.col("climate_stress_flag").cast("int")) * 100, 1).alias("pct_rows_stressed"))
emit("climate_stress_by_rain_category.csv", by_cat.orderBy("rain_order"))

by_state = s.groupBy("state", "rain_order", "rain_category").agg(
    F.count("*").alias("rows"),
    F.round(F.percentile_approx("yield_anomaly_pct", 0.5, 100000), 1).alias("median_yield_anomaly_pct"))
emit("climate_stress_by_state.csv", by_state.orderBy("state", "rain_order"))

emit("climate_stress_row_counts.csv",
     s.groupBy("source", "season").agg(F.count("*").alias("rows"),
                                       F.countDistinct("state", "district").alias("districts"),
                                       F.min("year").alias("from_year"), F.max("year").alias("to_year"))
      .orderBy("source", "season"))
