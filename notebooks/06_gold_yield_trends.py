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
    .filter(~F.lower("district").rlike(r"(^|_| )total$")) \
    .withColumn("decade", (F.floor(F.col("year") / 10) * 10).cast("int")) \
    .withColumn("district_key", F.concat_ws(" | ", "state", "district"))

gold.write.format("delta").mode("overwrite").option("overwriteSchema", "true") \
    .saveAsTable("workspace.default.gold_yield_trends")

g = spark.read.table("workspace.default.gold_yield_trends")
g.groupBy("source", "season").agg(
    F.count("*").alias("rows"), F.min("year").alias("from"), F.max("year").alias("to")
).orderBy("source", "season").show()

# COMMAND ----------

# Summary tables, printed as CSV for results/ in the repository.
def emit(name, sdf):
    print(f"===== results/{name} =====")
    print(sdf.toPandas().to_csv(index=False))

# Cross-source validation: ICRISAT vs DES Kharif rice, same district + same year
# (1997-2019). Yield, area and production each carry a unit conversion, so all
# three are checked. ICRISAT rice is annual and DES Kharif is one season, so
# area and production can legitimately sit below 1.00 where rabi rice is grown;
# yield should not.
r = g.filter((F.col("crop") == "rice") & F.col("year").between(1997, 2019))
i = r.filter("source = 'ICRISAT'").select("state", "district", "year", "yield_kg_ha", "area_ha", "production_t")
d = r.filter("source = 'DES' AND season = 'Kharif'").select("state", "district", "year", "yield_kg_ha", "area_ha", "production_t")
m = i.alias("i").join(d.alias("d"), ["state", "district", "year"])
rows = []
for metric in ["yield_kg_ha", "area_ha", "production_t"]:
    mm = m.filter((F.col(f"i.{metric}") > 0) & (F.col(f"d.{metric}") > 0))
    rows.append(mm.agg(
        F.lit(metric).alias("metric"),
        F.count("*").alias("matched_district_years"),
        F.round(F.percentile_approx(f"i.{metric}", 0.5, 100000), 0).alias("icrisat_median"),
        F.round(F.percentile_approx(f"d.{metric}", 0.5, 100000), 0).alias("des_kharif_median"),
        F.round(F.percentile_approx(F.col(f"d.{metric}") / F.col(f"i.{metric}"), 0.5, 100000), 2).alias("median_ratio_des_to_icrisat")))
emit("icrisat_des_validation.csv", rows[0].unionByName(rows[1]).unionByName(rows[2]))

# Rice yield trend (DES, all seasons and Kharif only) and state weighted yield
dr = g.filter((F.col("crop") == "rice") & (F.col("source") == "DES") & (F.col("yield_kg_ha") > 0))
emit("rice_yield_by_decade_des.csv",
     dr.groupBy("decade").agg(
         F.round(F.percentile_approx("yield_kg_ha", 0.5, 100000), 0).alias("median_yield_all_seasons"),
         F.round(F.percentile_approx(F.when(F.col("season") == "Kharif", F.col("yield_kg_ha")), 0.5, 100000), 0).alias("median_yield_kharif"),
         F.count("*").alias("rows")).orderBy("decade"))
emit("rice_weighted_yield_by_state_des.csv",
     dr.filter((F.col("area_ha") > 0) & (F.col("production_t") > 0)).groupBy("state").agg(
         F.round(F.sum("production_t"), 0).alias("production_t"),
         F.round(F.sum("production_t") / F.sum("area_ha") * 1000, 0).alias("weighted_yield_kg_ha"))
       .orderBy(F.desc("production_t")).limit(15))