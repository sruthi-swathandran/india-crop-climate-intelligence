# Databricks notebook source
from pyspark.sql import functions as F
import pandas as pd, requests, time, re

monsoon_seasons = ["Kharif", "Autumn", "Winter"]

def std(df):
    return df.withColumn("state", F.initcap(F.trim("state"))) \
             .withColumn("district", F.initcap(F.trim("district")))

yield_districts = spark.read.table("workspace.default.gold_yield_trends") \
    .filter((F.col("yield_kg_ha") > 0) & ((F.col("source") == "ICRISAT") | F.col("season").isin(monsoon_seasons))) \
    .select("state", "district").distinct()
weather_districts = std(spark.read.table("workspace.default.silver_weather")).select("state", "district").distinct()

missing = yield_districts.join(weather_districts, ["state", "district"], "left_anti") \
    .orderBy("state", "district").toPandas()
print(f"{len(missing)} districts to fill")
print(missing.to_string())

# COMMAND ----------

def in_india(lat, lon):
    return 6 <= lat <= 37.5 and 68 <= lon <= 97.5

def geocode(district, state):
    cleaned = re.sub(r"\(.*?\)", "", district).replace("-", " ").strip()
    queries = dict.fromkeys([f"{district}, {state}, India",
                             f"{cleaned}, {state}, India",
                             f"{cleaned} district, India"])
    for q in queries:
        time.sleep(1.1)
        try:
            r = requests.get("https://nominatim.openstreetmap.org/search",
                             params={"q": q, "format": "json", "limit": 1},
                             headers={"User-Agent": "capstone-crop-intelligence/1.0"}, timeout=10)
            res = r.json()
            if res:
                lat, lon = float(res[0]["lat"]), float(res[0]["lon"])
                if in_india(lat, lon):
                    return lat, lon
        except Exception:
            pass
    return None, None

# Name as it appears in the data -> name to search for
geocode_name = {
    "Nicobars": "Nicobar", "South Andamans": "South Andaman",
    "Visakhapatanam": "Visakhapatnam", "Leparada": "Lepa Rada",
    "North Cachar Hil": "Dima Hasao", "South Salmara Mancachar": "South Salmara-Mankachar",
    "Bhabhua Kaimur": "Kaimur", "Mungair": "Munger", "Sheikapura": "Sheikhpura",
    "Bemetra": "Bemetara", "Khairgarh Chhuikhadan Gandai": "Khairagarh", "Mahasmund": "Mahasamund",
    "Mohla Manpur Ambagarh Chouki": "Mohla", "Mungli": "Mungeli",
    "Chhotaudepur": "Chhota Udaipur", "Dohad": "Dahod", "Mahi Sagar": "Mahisagar",
    "Charki Dadri": "Charkhi Dadri", "Bilashpur": "Bilaspur Himachal Pradesh",
    "Lahul & Spiti": "Lahaul and Spiti", "Lahul And Spiti": "Lahaul and Spiti", "Leh Ladakh": "Leh",
    "Devghar Deogarh": "Deoghar", "East Singhbum": "East Singhbhum", "Gadva Garhwa": "Garhwa",
    "Khodrama Koderma": "Koderma", "Lohardagga": "Lohardaga", "Pakund Pakur": "Pakur",
    "Ramgadh": "Ramgarh", "Santhal Paragana Dumka": "Dumka", "Sariakela Kharsawan": "Seraikela Kharsawan",
    "Chamaraja Nagar": "Chamarajanagar", "Chickmagalur": "Chikkamagaluru", "Dakshin Kannad": "Dakshina Kannada",
    "Shimoge": "Shivamogga", "Uttar Kannad": "Uttara Kannada",
    "Amarawati": "Amravati", "Yeotmal": "Yavatmal", "Nuiland": "Niuland",
    "Mayurbhanja": "Mayurbhanj", "Nawarangpur": "Nabarangpur", "Firozepur": "Firozpur",
    "Swami Madhopur": "Sawai Madhopur",
    "Chidambanar Toothukudi": "Thoothukudi", "North Arcot Vellore": "Vellore", "Perambular": "Perambalur",
    "Ramananthapuram": "Ramanathapuram", "Sivagangai Pasumpon": "Sivaganga", "Virudhunagar Kamarajar": "Virudhunagar",
    "Jagitial": "Jagtial", "Jangoan": "Jangaon", "Jayashankar": "Jayashankar Bhupalpally",
    "Jayashankar Bhuppaly": "Jayashankar Bhupalpally", "Komaram Bheem Asifabad": "Komaram Bheem",
    "Kumurambheem Asifabad": "Komaram Bheem", "Macherial": "Mancherial", "Malkaigiri": "Medchal Malkajgiri",
    "Medchal": "Medchal Malkajgiri", "Narayanapet": "Narayanpet", "Rajanna": "Rajanna Sircilla",
    "Rajanna Siricilla": "Rajanna Sircilla", "Rangareddi": "Ranga Reddy", "Yadadri": "Yadadri Bhuvanagiri",
    "Amethi C.s.m.nagar": "Amethi", "Amroha J.b.fulenagar": "Amroha", "Buland Shahar": "Bulandshahr",
    "Kasganj Khansi Ram Nagar": "Kasganj", "Kushambi": "Kaushambi", "Kushi Nagar": "Kushinagar",
    "Kushi Nagar Padrauna": "Kushinagar", "Mahrajgani": "Maharajganj", "Mirzpur": "Mirzapur",
    "Rae - Bareily": "Raebareli", "Sant Kabeer Nagar": "Sant Kabir Nagar", "Santh Kabir Nagar": "Sant Kabir Nagar",
    "Santh Ravi Das Nagar Bhadoi": "Bhadohi", "Sidharthnagar": "Siddharthnagar",
    "Almorah": "Almora", "Champavat": "Champawat", "Pithorgarh": "Pithoragarh", "Rudra Prayag": "Rudraprayag",
    "Udam Singh Nagar": "Udham Singh Nagar", "Uttar Kashi": "Uttarkashi",
    "24 - Paraganas North": "North 24 Parganas", "24 - Paraganas South": "South 24 Parganas",
    "24 Paraganas North": "North 24 Parganas", "24 Paraganas South": "South 24 Parganas",
    "East Midnapore Purba Midnapore": "Purba Medinipur",
}
skip = {"Delhi_total"}  # a state total, not a district

todo = missing[~missing["district"].isin(skip)].reset_index(drop=True)
coords = []
for i, row in todo.iterrows():
    search_name = geocode_name.get(row["district"], row["district"])
    lat, lon = geocode(search_name, row["state"])
    coords.append({"state": row["state"], "district": row["district"], "lat": lat, "lon": lon})
    if i % 25 == 0:
        print(f"  {i}/{len(todo)}")

new_coords = pd.DataFrame(coords)
found = new_coords.dropna(subset=["lat"]).reset_index(drop=True)
print(f"\nGeocoded {len(found)}/{len(new_coords)}")
print("Still unmatched:")
print(new_coords[new_coords["lat"].isna()][["state", "district"]].to_string())

# COMMAND ----------

state_centres = spark.read.table("workspace.default.district_coords") \
    .groupBy("state").agg(F.avg("lat").alias("s_lat"), F.avg("lon").alias("s_lon")).toPandas()

chk = found.merge(state_centres, on="state", how="left")
chk["km_from_state_centre"] = (((chk["lat"] - chk["s_lat"]) ** 2 +
                               ((chk["lon"] - chk["s_lon"]) * 0.94) ** 2) ** 0.5 * 111).round(0)

print(chk.sort_values("km_from_state_centre", ascending=False)
         .head(12)[["state", "district", "lat", "lon", "km_from_state_centre"]].to_string())

# COMMAND ----------

def fetch_nasa_monsoon(lat, lon, district, state):
    r = requests.get("https://power.larc.nasa.gov/api/temporal/daily/point",
                     params={"parameters": "PRECTOTCORR", "community": "AG",
                             "latitude": lat, "longitude": lon,
                             "start": "19970101", "end": "20221231", "format": "JSON"},
                     timeout=60)
    precip = r.json()["properties"]["parameter"]["PRECTOTCORR"]
    df = pd.DataFrame(list(precip.items()), columns=["date", "precipitation_mm"])
    df["date"] = pd.to_datetime(df["date"], format="%Y%m%d")
    df = df[df["precipitation_mm"] >= 0]
    df["year"] = df["date"].dt.year
    df["month"] = df["date"].dt.month
    monsoon = df[df["month"].between(6, 9)].groupby("year")["precipitation_mm"].sum().reset_index()
    monsoon.columns = ["year", "monsoon_rainfall_mm"]
    monsoon["district"] = district
    monsoon["state"] = state
    monsoon["source"] = "NASA_POWER"
    return monsoon

nasa_new, failed = [], []
for i, row in found.iterrows():
    try:
        nasa_new.append(fetch_nasa_monsoon(row["lat"], row["lon"], row["district"], row["state"]))
    except Exception as e:
        failed.append(row["district"])
        print(f"  Failed: {row['district']} — {e}")
    time.sleep(1)

df_nasa_new = pd.concat(nasa_new, ignore_index=True)
print(f"Weather fetched: {len(nasa_new)} districts, {len(df_nasa_new)} rows | Failed: {len(failed)}")

# COMMAND ----------

def append_new(df_new, table, keys):
    existing = std(spark.read.table(table)).select(*keys).distinct()
    to_add = df_new.join(existing, keys, "left_anti").select(spark.read.table(table).columns)
    n = to_add.count()  # count BEFORE writing (lazy evaluation)
    to_add.write.format("delta").mode("append").saveAsTable(table)
    return n

coords_new = spark.createDataFrame(found[["state", "district", "lat", "lon"]]) \
    .withColumn("district_key", F.concat_ws(" | ", "state", "district"))
n1 = append_new(coords_new, "workspace.default.district_coords", ["state", "district"])

weather_new = spark.createDataFrame(df_nasa_new[["state", "district", "year", "monsoon_rainfall_mm", "source"]])
n2 = append_new(weather_new, "workspace.default.bronze_weather_nasa", ["state", "district"])

spark.read.table("workspace.default.bronze_weather_openmeteo") \
    .unionByName(spark.read.table("workspace.default.bronze_weather_nasa")) \
    .write.format("delta").mode("overwrite").option("overwriteSchema", "true") \
    .saveAsTable("workspace.default.silver_weather")

print(f"district_coords: +{n1} districts")
print(f"bronze_weather_nasa: +{n2} rows")
print(f"silver_weather now: {spark.read.table('workspace.default.silver_weather').count()} rows")