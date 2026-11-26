# Data dictionary

Conventions: snake_case in lakehouses, PascalCase in the warehouse. Timestamps: `*_utc` are UTC;
`*_local`, `pickup_ts` and `dropoff_ts` are New York wall-clock time (TLC publishes local times).
Money is in USD unless the column says `_eur`. Concentrations are in µg/m³ after Silver.

## Bronze (`lh_bronze`): raw, append-only

| Object | Grain | Source | Notes |
|---|---|---|---|
| `Files/bronze/nyc_taxi/yellow/year=YYYY/yellow_tripdata_YYYY-MM.parquet` | file per month | TLC CloudFront | byte-for-byte copy |
| `Files/bronze/nyc_taxi/reference/taxi_zone_lookup.csv` | 265 zones | TLC | LocationID → Borough / Zone / service_zone |
| `Files/bronze/<source>/run=<ts>/…json/csv` | API response | notebook fallback | raw payload archive |
| `bronze_openaq_daily` | sensor × day × load | OpenAQ `/sensors/{id}/days` | `location_id, location_name, locality, latitude, longitude, sensor_id, parameter, units, datetime_from_utc, datetime_from_local, value, summary_min/max/median, observed_count, percent_complete, ingested_at` |
| `bronze_worldbank_gdp` | country × year × load | World Bank `NY.GDP.MKTP.CD` | `country_iso3, country_name, indicator_id, indicator_name, year (text), value, ingested_at` |
| `bronze_ecb_fx` | day × load | ECB `EXR.D.USD.EUR.SP00.A` | `time_period (text), obs_value (USD per EUR), currency, currency_denom, ingested_at` |
| `bronze_weather_hourly` | location × hour × load | Open-Meteo archive (ERA5) | `location_name, latitude, longitude, time_utc` + 13 hourly variables, `ingested_at` |
| `bronze_ingestion_log` | file | nb_01 | download status per month (`downloaded / skipped_exists / not_available_404`) |

## Silver (`lh_silver`): cleaned, conformed, de-duplicated

### `silver_taxi_trips` (partitioned by `source_month`)
| Column | Type | Description |
|---|---|---|
| `trip_id` | string | SHA-256 of the dedup key (vendor, timestamps, zones, distance, amount, passengers) |
| `vendor_id` | int | 1 Creative Mobile, 2 Curb/VeriFone, 6 Myle, 7 Helix |
| `pickup_ts`, `dropoff_ts` | timestamp | meter engaged / disengaged, NYC local time |
| `passenger_count` | int | null → 1 (driver-entered; unknown treated as 1) |
| `trip_distance` | double | miles |
| `rate_code_id` | int | 1 standard, 2 JFK, 3 Newark, 4 Nassau/Westchester, 5 negotiated, 6 group, 99 unknown |
| `store_and_fwd_flag` | string | Y/N, trip held in vehicle memory before sending |
| `pu_location_id`, `do_location_id` | int | TLC taxi zone (FK → `silver_taxi_zones`) |
| `payment_type` | int | 0 flex fare, 1 card, 2 cash, 3 no charge, 4 dispute, 5 unknown, 6 voided |
| `fare_amount` … `cbd_congestion_fee` | double | fare components (USD), `cbd_congestion_fee` from 2025 |
| `total_amount` | double | total charged to passenger (excl. cash tips) |
| `trip_duration_min` | double | (dropoff − pickup) in minutes |
| `avg_speed_mph` | double | distance / duration |
| `pickup_date`, `pickup_hour`, `pickup_dow`, `is_weekend` | – | time features (dow: 1 = Sunday) |
| `source_month`, `source_file` | string | lineage back to the Bronze file |
| `_source`, `_processed_at` | – | audit columns |

### `silver_taxi_trips_quarantine`
Same columns as above plus `dq_reason`, one of: `missing_timestamp, pickup_outside_file_month, duration_lt_1min,
duration_gt_6h, distance_out_of_range, negative_amount, amount_gt_1000, speed_gt_80mph, missing_zone`.

### `silver_taxi_zones`
`location_id, borough, zone, service_zone, is_airport`

### `silver_air_quality_daily` (partitioned by `parameter`)
| Column | Description |
|---|---|
| `location_id`, `sensor_id`, `location_name` | OpenAQ station and sensor |
| `borough` | nearest NYC borough centroid (haversine) |
| `parameter` | `pm25, pm10, no2, o3, so2, co` |
| `measure_date` | local calendar day of the daily aggregate |
| `value_ugm3`, `unit` | concentration normalised to µg/m³ (ppb × MW / 24.45, ppm × 1000) |
| `value_original`, `units_original` | value as delivered by OpenAQ |
| `summary_min/max/median`, `observed_count`, `percent_complete` | hourly distribution and coverage of the day |
| `is_low_coverage` | `percent_complete < 75`; excluded from Gold facts |
| `aqi_category` | US EPA PM2.5 category (2024 breakpoints), pm25 rows only |

### `silver_air_quality_locations`
`location_id, location_name, locality, latitude, longitude, borough, distance_to_borough_centroid_km`

### `silver_fx_daily`
| Column | Description |
|---|---|
| `fx_date` | every calendar day |
| `usd_per_eur` | ECB reference rate (USD for 1 EUR), forward-filled on weekends and TARGET holidays |
| `eur_per_usd` | 1 / `usd_per_eur`, used to convert taxi revenue |
| `usd_per_eur_30d_avg` | 30-day trailing mean |
| `is_published_rate`, `source_rate_date` | whether the rate was published that day, and which day it came from |

### `silver_gdp_yearly`
`country_iso3, country_name, indicator_id, year, gdp_usd (current US$), gdp_growth_pct (YoY), is_reported`

### `silver_weather_hourly`
| Column | Description |
|---|---|
| `ts_utc`, `ts_local`, `date_local`, `hour_local` | hour start, UTC and New York time |
| `temperature_c`, `apparent_temperature_c`, `dew_point_c`, `relative_humidity_pct` | 2 m air |
| `precipitation_mm`, `rain_mm`, `snowfall_cm` | preceding-hour sums |
| `cloud_cover_pct`, `wind_speed_kmh`, `wind_gusts_kmh`, `wind_direction_deg`, `surface_pressure_hpa` | – |
| `weather_code` | WMO code |
| `weather_category` | clear / cloudy / fog / drizzle / rain / snow / thunderstorm |
| `temp_band` | freezing < 0 ≤ cold < 10 ≤ mild < 20 ≤ warm < 27 ≤ hot (°C) |
| `precip_intensity` | none < 0.1 ≤ light < 2.5 ≤ moderate < 7.6 ≤ heavy (mm/h) |
| `is_precipitating`, `precip_24h_mm`, `temp_change_3h_c`, `feels_like_delta_c` | derived |
| `is_severe` | thunderstorm, or gusts ≥ 60 km/h, or ≥ 7.6 mm/h rain, or ≥ 2 cm/h snow |

## Gold (`lh_gold`)

| Table | Grain | Key measures |
|---|---|---|
| `gold_dim_date` | day | `date_key (yyyymmdd)`, year … season, `is_weekend` |
| `gold_dim_zone` | zone | `zone_key`, borough, zone, service_zone, is_airport |
| `gold_dim_fx` | day | `usd_per_eur`, `eur_per_usd`, 30-day average |
| `gold_dim_gdp` | country × year | `gdp_usd`, `gdp_growth_pct` |
| `gold_fact_taxi_daily` | day × pickup zone | `trip_count`, `passenger_count`, `total_distance_mi`, `fare_amount_usd`, `tip_amount_usd`, `total_revenue_usd`, `total_revenue_eur` (trip-date FX), `avg_duration_min`, `avg_distance_mi`, `card_trip_count`, `airport_trip_count`, `avg_revenue_per_trip_usd/eur` |
| `gold_fact_air_quality_daily` | day × borough × pollutant | `avg/max/min_value_ugm3`, `station_count` |
| `gold_fact_weather_daily` | day | avg/min/max temperature, precipitation, snowfall, max gust, humidity, `precipitation_hours`, `severe_hours`, `dominant_weather_category` |
| `gold_weather_enriched_hourly` | hour | all `silver_weather_hourly` columns + `taxi_trips`, `taxi_revenue_usd`, `avg_fare_usd`, `avg_trip_minutes`, `avg_speed_mph`, `trips_vs_baseline` (trips ÷ mean trips for the same weekday-hour), `pm25_daily_ugm3`, `no2_daily_ugm3`. **Exported to TimescaleDB.** |
| `gold_mobility_air_quality_daily` | day × borough | trips, revenue USD/EUR, pm25/no2/o3, temperature, precipitation |
| `gold_correlation_summary` | borough × pollutant × lag | `pearson_r`, `n_days` (lag 1 = pollution on the following day) |
| `gold_hourly_profile_by_pollution` | hour × pollution level | `avg_trips` on high-PM2.5 days (≥ city 75th percentile) vs normal days |
| `dq_runs`, `dq_expectation_results` | run × dataset / expectation | Great Expectations results (nb_30) |

## Warehouse (`wh_analytics`)

| Table | Keys | Notes |
|---|---|---|
| `DimDate` | PK `DateKey` | from `gold_dim_date` |
| `DimBorough` | PK `BoroughKey` | union of zone and air-quality boroughs |
| `DimZone` | PK `ZoneKey`, FK `BoroughKey` | RLS-filtered |
| `DimFX` | PK `DateKey` | role-playing with `DimDate` |
| `DimGDP` | PK `GdpKey` (= Year × 1000 + country rank) | join on `Year` and `CountryIso3` |
| `DimPollutant` | PK `PollutantKey` | static, with WHO annual guideline |
| `FactTaxiDaily` | FK `DateKey`, `ZoneKey` | |
| `FactAirQualityDaily` | FK `DateKey`, `BoroughKey`, `PollutantKey` | RLS-filtered |
| `FactWeatherDaily` | FK `DateKey` | |
| `LoadAudit` | `LoadId`, `TableName` | rows loaded per run |
| `vw_taxi_daily_city`, `vw_mobility_air_quality`, `vw_economics_monthly` | – | reporting views |

All PK and FK constraints are `NOT ENFORCED`. The Fabric Warehouse requires this, and the load procedure
guarantees uniqueness.

## TimescaleDB (`weather` database)

| Object | Description |
|---|---|
| `weather_enriched` (hypertable, 30-day chunks, PK `location_name, ts_utc`) | the 36 columns of `enrich.OUTPUT_COLUMNS` + `ingested_at`. `source` = `fabric_gold` \| `open_meteo_api`. In api mode the pollutant columns are hourly CAMS model values. In fabric mode they are OpenAQ daily station means. |
| `weather_daily` (continuous aggregate, refreshed hourly) | daily temperature, precipitation, snowfall, gusts, PM2.5, trips, severe hours |
| `sync_runs` | one row per job run: window, rows upserted, status, error |
| `dq_runs`, `dq_expectation_results` | Great Expectations results from the bot / CLI |
