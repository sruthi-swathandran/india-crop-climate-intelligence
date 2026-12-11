# Databricks notebook source
# Geocode every district, then fetch June-September (monsoon) rainfall totals for 1997-2022.
# Open-Meteo is tried first. Its free tier counts a 26-year daily request as many API calls,
# so it hits the hourly cap after roughly 70 districts; the remaining districts use NASA POWER.

import requests, time
import pandas as pd
from pyspark.sql import functions as F

# COMMAND ----------

districts_pd = spark.read.table("workspace.default.gold_yield_trends") \
    .select("state", "district").distinct().toPandas()
print(f"Geocoding {len(districts_pd)} districts...")

def geocode_district(district, state):
    try:
        r = requests.get("https://nominatim.openstreetmap.org/search",
                         params={"q": f"{district}, {state}, India", "format": "json", "limit": 1},
                         headers={"User-Agent": "capstone-crop-intelligence/1.0"}, timeout=10)
        results = r.json()
        if results:
            return float(results[0]["lat"]), float(results[0]["lon"])
    except Exception:
        pass
    return None, None

coords = []
for i, row in districts_pd.iterrows():
    lat, lon = geocode_district(row["district"], row["state"])
    coords.append({"state": row["state"], "district": row["district"], "lat": lat, "lon": lon})
    if i % 50 == 0:
        print(f"  {i}/{len(districts_pd)} done...")
    time.sleep(1.1)  # Nominatim usage policy: max 1 request per second

df_coords = pd.DataFrame(coords)
print(f"Geocoded: {df_coords['lat'].notna().sum()}/{len(df_coords)}")
print("Unmatched (handled later by 09_weather_incremental):")
print(df_coords[df_coords["lat"].isna()][["state", "district"]].to_string())

# COMMAND ----------

spark.createDataFrame(df_coords.dropna(subset=["lat", "lon"])) \
    .write.format("delta").mode("overwrite").option("overwriteSchema", "true") \
    .saveAsTable("workspace.default.district_coords_raw")

# Spark compares text case-sensitively but Power BI doesn't, so "Kanpur Nagar" and "Kanpur nagar"
# are two keys here and a duplicate key there. Standardize the names, then keep one row per key.
coords_std = spark.read.table("workspace.default.district_coords_raw") \
    .withColumn("state", F.initcap(F.trim("state"))) \
    .withColumn("district", F.initcap(F.trim("district"))) \
    .withColumn("district_key", F.concat_ws(" | ", "state", "district")) \
    .dropDuplicates(["district_key"])

coords_std.write.format("delta").mode("overwrite").option("overwriteSchema", "true") \
    .saveAsTable("workspace.default.district_coords")
print(f"district_coords: {coords_std.count()} districts")

# COMMAND ----------

class OpenMeteoError(Exception):
    pass

def to_monsoon(df, district, state, source):
    df = df[df["precipitation_mm"] >= 0]  # NASA POWER marks missing days as -999
    jjas = df[df["date"].dt.month.between(6, 9)].copy()
    jjas["year"] = jjas["date"].dt.year
    monsoon = jjas.groupby("year")["precipitation_mm"].sum().reset_index()
    monsoon.columns = ["year", "monsoon_rainfall_mm"]
    monsoon["district"] = district
    monsoon["state"] = state
    monsoon["source"] = source
    return monsoon

def fetch_openmeteo_monsoon(lat, lon, district, state):
    r = requests.get("https://archive-api.open-meteo.com/v1/archive",
                     params={"latitude": lat, "longitude": lon,
                             "start_date": "1997-01-01", "end_date": "2022-12-31",
                             "daily": "precipitation_sum", "timezone": "Asia/Kolkata"},
                     timeout=30)
    data = r.json()
    if "daily" not in data:
        raise OpenMeteoError(data.get("reason", data))
    df = pd.DataFrame({"date": pd.to_datetime(data["daily"]["time"]),
                       "precipitation_mm": data["daily"]["precipitation_sum"]})
    return to_monsoon(df, district, state, "OpenMeteo")

def fetch_nasa_monsoon(lat, lon, district, state):
    r = requests.get("https://power.larc.nasa.gov/api/temporal/daily/point",
                     params={"parameters": "PRECTOTCORR", "community": "AG",
                             "latitude": lat, "longitude": lon,
                             "start": "19970101", "end": "20221231", "format": "JSON"},
                     timeout=60)
    precip = r.json()["properties"]["parameter"]["PRECTOTCORR"]
    df = pd.DataFrame(list(precip.items()), columns=["date", "precipitation_mm"])
    df["date"] = pd.to_datetime(df["date"], format="%Y%m%d")
    return to_monsoon(df, district, state, "NASA_POWER")

# COMMAND ----------

coords_pd = spark.read.table("workspace.default.district_coords").toPandas()

openmeteo = []
for i, row in coords_pd.iterrows():
    try:
        openmeteo.append(fetch_openmeteo_monsoon(row["lat"], row["lon"], row["district"], row["state"]))
    except OpenMeteoError as e:
        print(f"Open-Meteo stopped after {len(openmeteo)} districts: {e}")
        break
    except Exception as e:
        print(f"  Failed: {row['district']}, {row['state']} - {e}")
    time.sleep(1)

df_om = pd.concat(openmeteo, ignore_index=True)
spark.createDataFrame(df_om[["state", "district", "year", "monsoon_rainfall_mm", "source"]]) \
    .write.format("delta").mode("overwrite").option("overwriteSchema", "true") \
    .saveAsTable("workspace.default.bronze_weather_openmeteo")
print(f"bronze_weather_openmeteo: {df_om[['state', 'district']].drop_duplicates().shape[0]} districts, {len(df_om)} rows")

# COMMAND ----------

done = set(zip(df_om["state"], df_om["district"]))
remaining = coords_pd[[(s, d) not in done for s, d in zip(coords_pd["state"], coords_pd["district"])]] \
    .reset_index(drop=True)
print(f"Fetching {len(remaining)} districts from NASA POWER...")

nasa, failed = [], []
for i, row in remaining.iterrows():
    try:
        nasa.append(fetch_nasa_monsoon(row["lat"], row["lon"], row["district"], row["state"]))
    except Exception as e:
        failed.append(row["district"])
        print(f"  Failed: {row['district']}, {row['state']} - {e}")
    if i % 50 == 0:
        print(f"  {i}/{len(remaining)} done...")
    time.sleep(1)

df_nasa = pd.concat(nasa, ignore_index=True)
spark.createDataFrame(df_nasa[["state", "district", "year", "monsoon_rainfall_mm", "source"]]) \
    .write.format("delta").mode("overwrite").option("overwriteSchema", "true") \
    .saveAsTable("workspace.default.bronze_weather_nasa")
print(f"bronze_weather_nasa: {len(nasa)} districts, {len(df_nasa)} rows | failed: {len(failed)}")
