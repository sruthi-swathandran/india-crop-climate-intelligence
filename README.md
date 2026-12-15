# India District Crop & Climate Intelligence

An end-to-end data engineering pipeline on **Databricks (PySpark + Delta Lake)** that joins 30 years of district-level crop statistics from two government sources with monsoon rainfall from two weather APIs, then measures how monsoon failures hit crop yields in each of India's districts. Results are served in a two-page **Power BI** dashboard.

![Climate stress dashboard](screenshots/Climate_Stress_India.png)

## Key findings

**A severe monsoon failure cuts kharif crop yield by about a quarter; a merely deficient one costs almost nothing.**
Median kharif yield change against the average of the previous five calendar years (at least three of them with data), grouped by that year's monsoon rainfall (IMD categories):

| Monsoon rainfall (vs. district's 1997-2022 mean) | Median yield change | Kharif rows |
|---|---:|---:|
| Large Deficient (60% or more below) | **-25.2%** | 728 |
| Deficient (20-59% below) | -0.5% | 39,393 |
| Normal (within ±19%) | +4.0% | 103,956 |
| Excess (20-59% above) | +4.6% | 38,916 |
| Large Excess (60% or more above) | +2.1% | 5,495 |

A row is one district, crop, year, source and season, so the same district's rice in one year can appear up to four times (ICRISAT annual, DES Kharif, Autumn and Winter). Rows are not independent observations, and no confidence interval is reported yet. Source: [`results/climate_stress_by_rain_category.csv`](results/climate_stress_by_rain_category.csv).

- **Too much rain also hurts, but far less.** Large Excess sits below Normal (flooding, waterlogging), so the relationship is an inverted U, with drought on the steep side.
- **Irrigation is the buffer.** Stress clusters in the rain-fed belts of Gujarat, Rajasthan, Marathwada and interior Karnataka. Irrigated Punjab and Haryana barely react. In Rajasthan, a severe monsoon failure costs **-46.3%** (315 rows), against +13.2% in a normal year ([`results/climate_stress_by_state.csv`](results/climate_stress_by_state.csv)).
- **Rice yields rose 56% in three decades** (DES median across seasons, 1,730 kg/ha in 1997-99 to 2,700 kg/ha in 2020-22; 52% for Kharif rice alone), with most of the gain after 2010. Punjab's production-weighted rice yield is 3,900 kg/ha, more than double Chhattisgarh's 1,540 ([`results/rice_yield_by_decade_des.csv`](results/rice_yield_by_decade_des.csv), [`results/rice_weighted_yield_by_state_des.csv`](results/rice_weighted_yield_by_state_des.csv)).

## Architecture

```mermaid
flowchart LR
    subgraph Sources
        S1["ICRISAT district database<br/>CSV, 1990-2019"]
        S2["DES crop statistics portal<br/>25 HTML-as-XLS files<br/>6 seasons, 1997-2022"]
        S3["Nominatim<br/>geocoding API"]
        S4["Open-Meteo<br/>archive API"]
        S5["NASA POWER API"]
    end

    subgraph Bronze["Bronze: raw Delta tables"]
        B1[bronze_icrisat]
        B2["bronze_des<br/>+ 4 season tables"]
        B3["bronze_weather_openmeteo<br/>bronze_weather_nasa"]
        B4[district_coords]
    end

    subgraph Silver["Silver: cleaned, long format"]
        V1[silver_icrisat]
        V2["silver_des<br/>(with season)"]
        V3[silver_weather]
    end

    subgraph Gold["Gold: analysis-ready"]
        G1["gold_yield_trends<br/>810k rows, standard units"]
        G2["gold_climate_stress<br/>188k kharif rows"]
    end

    S1 --> B1 --> V1 --> G1
    S2 --> B2 --> V2 --> G1
    G1 -- district list --> S3 --> B4
    B4 --> S4 --> B3
    B4 --> S5 --> B3
    B3 --> V3 --> G2
    G1 --> G2
    G2 --> PBI["Power BI<br/>dashboard"]
    G1 --> PBI
    B4 --> PBI
```

## Data sources

| Source | What it provides | Coverage | Access |
|---|---|---|---|
| [ICRISAT District Level Database](http://data.icrisat.org/dld/src/about-dld.html) | Area, production and yield for 20+ field crops | 1990-2019, 20 states | Free download |
| [DES Crop Production Statistics](https://data.desagri.gov.in/website/crops-apy-report-web) (Ministry of Agriculture) | Area, production and yield for 100+ crops by season | 1997-2022, all states | Free download |
| [Open-Meteo Historical Weather API](https://open-meteo.com/en/docs/historical-weather-api) | Daily precipitation (ERA5, ~25 km grid) | 1997-2022 | Free, no key |
| [NASA POWER API](https://power.larc.nasa.gov/) | Daily precipitation (MERRA-2, ~50 km grid) | 1997-2022 | Free, no key |
| [Nominatim (OpenStreetMap)](https://nominatim.org/) | District coordinates | 916 districts | Free, 1 req/sec |

## Pipeline

Run the notebooks in number order.

| # | Notebook | Layer | Output | What it does |
|---|---|---|---|---|
| 01 | `bronze_icrisat` | Bronze | `bronze_icrisat` | Loads the ICRISAT CSV and makes column names Delta-safe |
| 02 | `bronze_des_whole_year` | Bronze | `bronze_des` | Parses the DES "Whole Year" report (HTML saved as `.xls`) and flattens its 3-level headers |
| 03 | `bronze_des_seasons` | Bronze | `bronze_des_kharif`, `_rabi`, `_summer`, `_aut_winter` | Loads 24 season files (the portal times out on the full range, so each season is exported in year chunks) and combines them |
| 04 | `silver_icrisat` | Silver | `silver_icrisat` | Converts the `-1` null marker to NULL and unpivots ~75 crop-metric columns to long format |
| 05 | `silver_des` | Silver | `silver_des` | Unpivots 5 DES tables and extracts crop, season and metric from each column name with one regex |
| 06 | `gold_yield_trends` | Gold | `gold_yield_trends` | Unions both sources, standardizes units and names, drops state-total rows, cross-validates the two sources and prints the yield-trend summaries |
| 07 | `weather_ingestion` | Bronze | `district_coords`, `bronze_weather_*` | Geocodes districts, then fetches monsoon rainfall from Open-Meteo with NASA POWER as the fallback |
| 08 | `silver_weather` | Silver | `silver_weather` | Combines both weather sources |
| 09 | `weather_incremental` | Bronze/Silver | appends to `district_coords`, `bronze_weather_nasa` | Fills in districts that only appear under misspelled or new names (idempotent) |
| 10 | `gold_climate_stress` | Gold | `gold_climate_stress` | Rainfall anomaly, detrended yield anomaly, IMD categories and the climate stress flag; prints the summary tables |

`utils/status_check.py` reports which tables exist and how complete each layer is.

### Results

Notebooks 06 and 10 print their summary tables as CSV, and those are committed in [`results/`](results/), so every number in this README can be checked without a Databricks account:

| File | What it holds |
|---|---|
| `climate_stress_by_rain_category.csv` | The headline table above |
| `climate_stress_by_state.csv` | The same, per state |
| `climate_stress_row_counts.csv` | Kharif rows, districts and years per source and season |
| `icrisat_des_validation.csv` | ICRISAT against DES Kharif rice: yield, area and production |
| `rice_yield_by_decade_des.csv`, `rice_weighted_yield_by_state_des.csv` | The rice trend figures |
| `baseline_fix_comparison.csv` | The headline table before and after the baseline correction below |

## Engineering problems worth describing

**1. The ".xls" files were HTML.** The DES portal exports HTML tables with an `.xls` extension and a 3-level column header (crop / season / metric). `pd.read_html` plus a header-flattening function turned 300+ nested columns into names like `rice_kharif_yield_tonne_hectare`, which a single regex then splits into crop, season and metric.

**2. "Whole Year" is not a total.** The first DES download used the "Whole Year" season, which sounds like an annual total. It isn't: it is a separate category for year-round crops such as sugarcane and banana. The symptom was 56 DES rice rows against ICRISAT's 5,688 for the same decade. Re-ingesting all six seasons gave 100 times more rice data. Once seasons were modeled, the two sources could be compared: **across 6,037 matching district-years, ICRISAT and DES rice yields agree with a median ratio of 1.00**, and so do area and production ([`results/icrisat_des_validation.csv`](results/icrisat_des_validation.csv)).

**3. A weather API that ran out after 66 districts.** Open-Meteo's free tier counts a 26-year daily request as many calls, so adding delays didn't help. The pipeline switches to NASA POWER for the rest. The two sources disagree in absolute terms (for Pune in 1997, NASA's coarser grid reads 1,271 mm against Open-Meteo's 896 mm), but they agree on which years were wet or dry. So rainfall is scored as an anomaly against each district's *own* mean. That cancels the bias between sources, provided each district's series comes from one source. Eight districts did not: they had been fetched under two spellings ("Kanpur Nagar" and "Kanpur nagar"), one from each API, and were averaged together once the names were standardized. Notebook 10 now keeps one source per district and stops if any district still has two.

**4. Keys that matched in Spark but clashed in Power BI.** "Kanpur Nagar" (ICRISAT) and "Kanpur nagar" (DES) are two keys in case-sensitive Spark, but a duplicate key in case-insensitive Power BI, which refused the relationship. Names are standardized in the Gold layer so the key is unique on both platforms.

**5. Units differ by a factor of 1,000.** ICRISAT reports area in thousands of hectares and yield in kg/ha; DES reports hectares and tonnes/ha. Everything is converted to `area_ha`, `production_t` and `yield_kg_ha` in Gold, and the cross-source check above confirms the conversion.

**6. Means lie, trends mislead.** Percentage yield changes range from -77% to +243% between the 1st and 99th percentiles, so medians are used throughout. Yields also rise every year with better seeds, so each year is compared with the district's previous 5-year average rather than its long-run mean. Otherwise every early year looks like a failure.

**7. A five-row window is not a five-year window.** The first version took the previous five *rows*. 44% of district-crop series have missing years, so for those the window reached back further than five years, to lower yields, and flattered the anomaly. The baseline now covers the previous five *calendar* years and needs at least three of them to have data. The finding survived and sharpened: Large Deficient moved from -20.8% to -25.2%, at the cost of 372 rows that had no proper baseline ([`results/baseline_fix_comparison.csv`](results/baseline_fix_comparison.csv)).

**8. One district, many spellings.** 110 districts appeared only under misspelled, merged or post-2016 names ("Chickmagalur", "Bhabhua Kaimur", new Telangana districts). A correction dictionary maps each to a searchable name. Those 110 points are checked against India's bounding box and their distance from the state's other districts, and new rows are appended with an anti-join so re-running never duplicates data. The first ~800 districts, geocoded in notebook 07, have not been through the same checks yet.

## Method notes

- **Monsoon rainfall:** total precipitation from June to September at the district centroid.
- **Rainfall categories** follow the India Meteorological Department's departure-from-normal bands, with each district's 1997-2022 mean as its normal.
- **Yield anomaly:** `(yield - baseline) / baseline`, where the baseline is the mean yield of the previous five calendar years, computed per district, crop, source and season, and only where at least three of those years have data.
- **Climate stress flag:** a Deficient or Large Deficient monsoon *and* a yield anomaly below -10%.
- **Kharif scope:** DES Kharif, Autumn (*aus*) and Winter (*aman*) rice seasons, plus ICRISAT's monsoon crops. Rabi and Summer (*boro*) crops are irrigated and excluded.

## Limitations

- Rainfall is sampled at one point per district rather than averaged over the district's area, and NASA POWER's ~50 km grid is coarse for small districts.
- District boundaries changed often after 2014. Renamed and split districts are geocoded individually but not yet merged into a single lineage.
- ICRISAT ends in 2019, so 2020-2022 comes from DES only.
- The analysis shows association, not causation: pests, prices and policy also move yields.
- No confidence intervals yet. The Large Deficient row rests on 728 rows concentrated in a few drought years, so its effective sample is much smaller than 728. Small state cells are noisy: Jammu and Kashmir's Large Deficient median of +170% comes from 11 rows.
- Some districts still appear under two names (Orissa and Odisha are treated as separate states in DES).
- Only the 110 districts geocoded in notebook 09 have been checked for wrong matches; the rest rely on Nominatim's first result.

## Dashboard

Two pages in Power BI Desktop, Import mode from a Databricks SQL warehouse. The `.pbix` file is not in the repository: it holds a materialised copy of the Gold tables and the connection details of the author's workspace. The screenshots show both pages.

| Climate Stress, filtered to Rajasthan | Yield Trends |
|---|---|
| ![Rajasthan](screenshots/Climate_Stress_Rajasthan.png) | ![Yield trends](screenshots/yield_trends.png) |

## Reproduce it

1. Create a [Databricks Free Edition](https://www.databricks.com/learn/free-edition) workspace and a Unity Catalog volume at `/Volumes/workspace/default/raw_data/`.
2. Download the source data into that volume:
   - ICRISAT: `ICRISAT-District Level Data.csv` (unapportioned district data).
   - DES: report type "Horizontal Crop and Vertical Year", all states, districts and crops, Excel format. Save the "Whole Year" season as `horizontal_crop_vertical_year_report (4).xls`, and Kharif, Rabi, Summer and Autumn+Winter in year chunks named `des_kharif_1997_2001.xls`, `des_rabi_...`, `des_summer_...`, `des_aut_winter_...`.
3. Import the notebooks (**File > Import** accepts these `.py` files) and run them in order. Notebook 07 takes about an hour because of API rate limits.
4. To rebuild the dashboard, connect Power BI Desktop to your own SQL warehouse (**Get data > Databricks**, Import mode) and load `gold_climate_stress`, `gold_yield_trends` and `district_coords`.

## Stack

Databricks Free Edition (serverless) · PySpark · Delta Lake · Unity Catalog · pandas · REST APIs · Power BI · DAX

---

Built by [Sruthi Swathandran](https://github.com/sruthi-swathandran)
