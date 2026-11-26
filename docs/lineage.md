# Lineage

## End-to-end lineage (item level)

```mermaid
flowchart LR
  classDef src fill:#eef,stroke:#88a;
  classDef bronze fill:#f3e3d3,stroke:#b07b4f;
  classDef silver fill:#e8e8ec,stroke:#8a8a9a;
  classDef gold fill:#fbf0c8,stroke:#c9a227;
  classDef ext fill:#e4f4e8,stroke:#4a9a5f;

  TLC[TLC CloudFront<br/>Parquet + zone CSV]:::src --> PLT[pl_ingest_nyc_taxi<br/>Copy]
  PLT --> BF[lh_bronze Files<br/>nyc_taxi/…parquet]:::bronze
  OAQ[OpenAQ v3]:::src --> DFO[df_openaq] --> B1[bronze_openaq_daily]:::bronze
  WB[World Bank]:::src --> DFW[df_worldbank_gdp] --> B2[bronze_worldbank_gdp]:::bronze
  ECB[ECB]:::src --> DFE[df_ecb_fx] --> B3[bronze_ecb_fx]:::bronze
  OM[Open-Meteo]:::src --> DFM[df_weather] --> B4[bronze_weather_hourly]:::bronze

  BF --> N10[nb_10_silver_taxi] --> S1[silver_taxi_trips<br/>silver_taxi_trips_quarantine<br/>silver_taxi_zones]:::silver
  B1 --> N11[nb_11_silver_air_quality] --> S2[silver_air_quality_daily<br/>silver_air_quality_locations]:::silver
  B2 & B3 --> N12[nb_12_silver_economy] --> S3[silver_fx_daily<br/>silver_gdp_yearly]:::silver
  B4 --> N13[nb_13_silver_weather] --> S4[silver_weather_hourly]:::silver

  S1 & S2 & S3 & S4 --> N20[nb_20_gold_model] --> G[gold_dim_* · gold_fact_*<br/>gold_weather_enriched_hourly<br/>gold_mobility_air_quality_daily<br/>gold_correlation_summary]:::gold
  G --> SP[usp_load_star_schema] --> WH[wh_analytics star schema + views]:::gold --> PBI[Power BI report]
  G --> N40[nb_40_visualizations]
  S1 & S2 & S3 & S4 --> N30[nb_30_data_quality_gx] --> DQ[dq_runs · dq_expectation_results<br/>Files/dq_reports]:::gold
  G -- gold_weather_enriched_hourly --> WS[weather_sync job]:::ext --> TS[(TimescaleDB<br/>weather_enriched)]:::ext --> GR[Grafana]:::ext
  S1 & S2 & S3 & S4 -- DQ_SOURCE=fabric --> BOT[Telegram DQ bot]:::ext
  TS --> BOT --> TS
```

Fabric's **lineage view** (workspace → *Lineage*) shows the item-level part automatically: pipelines → dataflows →
lakehouses → notebooks → warehouse → semantic model → report. Purview / the OneLake catalog shows the same
graph across workspaces (see [governance.md](governance.md)).

## Column-level lineage (key measures)

| Target | Derived from | Rule |
|---|---|---|
| `FactTaxiDaily.TotalRevenueEur` | `silver_taxi_trips.total_amount`, `silver_fx_daily.eur_per_usd` | Σ(total_amount × eur_per_usd of the pickup date) |
| `FactTaxiDaily.AvgRevenuePerTripUsd` | `total_amount`, trip count | Σ total_amount / count(*) |
| `silver_fx_daily.usd_per_eur` | `bronze_ecb_fx.obs_value` | latest load per date, forward-filled across non-business days |
| `silver_air_quality_daily.value_ugm3` | `bronze_openaq_daily.value, units, parameter` | ppm/ppb → µg/m³ with molecular weight at 25 °C |
| `silver_air_quality_daily.borough` | station lat/lon | nearest borough centroid |
| `FactAirQualityDaily.AvgValueUgm3` | `silver_air_quality_daily.value_ugm3` | mean over stations in the borough, low-coverage days excluded |
| `gold_weather_enriched_hourly.trips_vs_baseline` | hourly trip counts | trips ÷ mean(trips) for the same day-of-week and hour |
| `gold_correlation_summary.pearson_r` | `gold_mobility_air_quality_daily` | `corr(trip_count, pm25 / no2)` per borough, lag 0 / 1 day |
| `weather_enriched.*` (TimescaleDB) | `gold_weather_enriched_hourly` | 1:1 copy; `pm25_daily_ugm3 → pm25_ugm3` |

## Star schema

```mermaid
erDiagram
  DimDate ||--o{ FactTaxiDaily : DateKey
  DimZone ||--o{ FactTaxiDaily : ZoneKey
  DimFX ||--o{ FactTaxiDaily : DateKey
  DimBorough ||--o{ DimZone : BoroughKey
  DimDate ||--o{ FactAirQualityDaily : DateKey
  DimBorough ||--o{ FactAirQualityDaily : BoroughKey
  DimPollutant ||--o{ FactAirQualityDaily : PollutantKey
  DimDate ||--o{ FactWeatherDaily : DateKey
  DimDate }o--|| DimGDP : "Year (+ CountryIso3 = USA)"

  FactTaxiDaily {
    int DateKey
    int ZoneKey
    int TripCount
    decimal TotalRevenueUsd
    decimal TotalRevenueEur
    decimal AvgRevenuePerTripUsd
  }
  FactAirQualityDaily {
    int DateKey
    int BoroughKey
    int PollutantKey
    decimal AvgValueUgm3
    int StationCount
  }
  FactWeatherDaily {
    int DateKey
    decimal AvgTemperatureC
    decimal TotalPrecipitationMm
    int SevereHours
  }
```

Power BI relationships: `DimDate[DateKey]` 1→* to each fact; `DimZone[ZoneKey]` 1→* `FactTaxiDaily`;
`DimBorough[BoroughKey]` 1→* `DimZone` and `FactAirQualityDaily`, so a borough slicer filters both facts;
`DimPollutant` 1→* `FactAirQualityDaily`; `DimFX[DateKey]` 1→1 `DimDate[DateKey]`. `DimGDP` (country × year)
stays **unrelated**. Measures look it up with `TREATAS(VALUES(DimDate[Year]), DimGDP[Year])` and
`CountryIso3 = "USA"` (see `fabric/powerbi/measures.dax`). The warehouse views join it on `Year` the same way.
