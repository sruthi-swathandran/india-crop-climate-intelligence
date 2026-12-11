# Databricks notebook source
# Silver Layer - ICRISAT
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType

# Load Bronze table
df = spark.read.table("workspace.default.bronze_icrisat")

# Step 1: Replace -1.0 with NULL across all numeric columns
numeric_cols = [c for c, t in df.dtypes if t == 'double']

for col in numeric_cols:
    df = df.withColumn(col, F.when(F.col(col) == -1.0, None).otherwise(F.col(col)))

print("Nulls replaced. Sample check:")
df.select("dist_code", "year", "state_name", "dist_name", 
          "rice_area_1000_ha", "rice_production_1000_tons").show(5)

# COMMAND ----------

# Step 2: Unpivot wide -> long
# Identify key columns vs metric columns
key_cols = ["dist_code", "year", "state_code", "state_name", "dist_name"]
metric_cols = [c for c in df.columns if c not in key_cols]

# Build stack expression
stack_expr = f"stack({len(metric_cols)}, " + \
    ", ".join([f"'{c}', `{c}`" for c in metric_cols]) + \
    ") as (raw_metric, value)"

df_long = df.select(key_cols + [F.expr(stack_expr)])

# Step 3: Parse crop, metric_type from raw_metric column
# e.g. "rice_area_1000_ha" -> crop="rice", metric="area"
# e.g. "rice_production_1000_tons" -> crop="rice", metric="production"
# e.g. "rice_yield_kg_per_ha" -> crop="rice", metric="yield"

def extract_crop_metric(col_name):
    if '_area_' in col_name:
        parts = col_name.split('_area_')
        return parts[0], 'area'
    elif '_production_' in col_name:
        parts = col_name.split('_production_')
        return parts[0], 'production'
    elif '_yield_' in col_name:
        parts = col_name.split('_yield_')
        return parts[0], 'yield'
    else:
        return col_name, 'other'

from pyspark.sql.functions import udf
from pyspark.sql.types import ArrayType, StringType

@udf(ArrayType(StringType()))
def parse_metric(raw_metric):
    if '_area_' in raw_metric:
        return [raw_metric.split('_area_')[0], 'area']
    elif '_production_' in raw_metric:
        return [raw_metric.split('_production_')[0], 'production']
    elif '_yield_' in raw_metric:
        return [raw_metric.split('_yield_')[0], 'yield']
    else:
        return [raw_metric, 'other']

df_long = df_long.withColumn("parsed", parse_metric(F.col("raw_metric"))) \
    .withColumn("crop", F.col("parsed")[0]) \
    .withColumn("metric_type", F.col("parsed")[1]) \
    .drop("parsed", "raw_metric") \
    .filter(F.col("metric_type") != "other") \
    .filter(F.col("value").isNotNull())

print("Shape:", df_long.count(), "rows")
df_long.show(5)

# COMMAND ----------

# Step 4: Write Silver ICRISAT table
df_long.write \
    .format("delta") \
    .mode("overwrite") \
    .saveAsTable("workspace.default.silver_icrisat")

print("Silver ICRISAT table written successfully.")
print("Final schema:")
df_long.printSchema()