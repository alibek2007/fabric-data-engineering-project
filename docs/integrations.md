# External integrations

Both integrations live in [`integrations/`](../integrations) and run with Docker Compose. They also run as plain
Python, which is how they were tested.

```mermaid
flowchart LR
  G[(Fabric lh_gold<br/>gold_weather_enriched_hourly)] -- "WEATHER_SOURCE=fabric<br/>delta-rs over OneLake, watermark −48 h" --> J
  OM[(Open-Meteo weather +<br/>air-quality API)] -- "WEATHER_SOURCE=api" --> J
  J[weather_sync<br/>every 60 min] -- "COPY → temp table →<br/>INSERT … ON CONFLICT" --> T[(TimescaleDB<br/>weather_enriched hypertable)]
  T --> CA[(weather_daily<br/>continuous aggregate)]
  T & CA --> GR[Grafana<br/>NYC Weather × Mobility]
  J --> SR[(sync_runs)] --> GR
  U((Telegram user)) -- "/check, buttons, /subscribe" --> BOT[DQ bot]
  BOT --> GX[Great Expectations<br/>69 expectations]
  S[(Fabric lh_silver)] & P[(public APIs)] & T --> GX
  GX --> R[summary message +<br/>HTML report] --> U
  GX --> DQ[(dq_runs ·<br/>dq_expectation_results)] --> GR2[Grafana<br/>Data Quality]
```

---

## 1. Weather → TimescaleDB → Grafana

### What "enriched" means
Raw hourly weather plus derived features, joined in Fabric with taxi demand and air quality:

* weather features: `weather_category`, `temp_band`, `precip_intensity`, `precip_24h_mm`, `temp_change_3h_c`,
  `feels_like_delta_c`, `is_severe`, local time;
* mobility, fabric source only: `taxi_trips`, `taxi_revenue_usd`, `avg_fare_usd`, `avg_trip_minutes`,
  `avg_speed_mph`, `trips_vs_baseline`;
* air quality: `pm25_ugm3`, `no2_ugm3` (and `o3_ugm3` in api mode).

The rules are implemented twice and kept identical: in Spark (`nb_13_silver_weather`) and in pandas
(`weather_sync/enrich.py`). `tests/test_enrich.py` pins the boundaries.

### Why TimescaleDB
It is PostgreSQL. That gives idempotent upserts (`ON CONFLICT`), SQL that Grafana's built-in datasource
understands, hypertables (30-day chunks), continuous aggregates for the daily rollup and native compression.
InfluxDB was the alternative, but upserting corrected history is more awkward there.

### The job (`weather_sync/sync_weather.py`)
| Behaviour | Detail |
|---|---|
| Schedule | built-in loop (`SYNC_INTERVAL_MINUTES`, default 60). `--once` for cron or a Kubernetes CronJob |
| Incremental | `fabric`: rows with `ts_utc > max(ts_utc) − 48 h`. `api`: last `PAST_DAYS` days. First run backfills `BACKFILL_DAYS` |
| Idempotent | COPY into a temp table, then `INSERT … ON CONFLICT (location_name, ts_utc) DO UPDATE` |
| Continuity | rolling features use a 1-day lead-in. Archive and forecast responses are merged **before** enrichment |
| Observability | `sync_runs` row per run (window, rows, status, error) → Grafana *Pipeline health* |
| Schema | created on start; hypertable, continuous aggregate and compression policy when TimescaleDB is present |

### Run it
```powershell
cd integrations
Copy-Item .env.example .env
docker compose up -d --build
docker compose logs -f weather-sync          # "sync ok: N rows upserted …"
```
Open <http://localhost:3000> (admin/admin). The **NYC Weather × Mobility** dashboard is the home page.

To copy from Fabric instead of the public API:
1. In Entra ID, create an app registration with a client secret. Enable the tenant setting
   *Service principals can use Fabric APIs*. Add the app to the workspace as **Contributor**.
2. In `.env`, set `WEATHER_SOURCE=fabric`, `FABRIC_WORKSPACE=<workspace name or id>`, `AZURE_TENANT_ID`,
   `AZURE_CLIENT_ID` and `AZURE_CLIENT_SECRET`.
3. Run `docker compose up -d weather-sync`. The taxi panels now fill in.

### Dashboard panels
*Now:* temperature, feels-like, 24 h precipitation, PM2.5 (EPA colours), severe hours, last sync status.
*Weather:* temperature, dew point, precipitation bars and 24 h sum, wind and gusts (60 km/h threshold),
PM2.5/NO₂/O₃, weather-category donut, daily temperature range.
*Weather × mobility:* trips vs temperature, demand index by weather category, trips by temperature band,
trip duration and speed by rain intensity, daily rollup from the continuous aggregate.
*Pipeline health:* job run log. Severe-weather hours are shown as annotations on the time series.

Dashboards are code: edit `grafana/build_dashboards.py`, then run `python grafana/build_dashboards.py`.

---

## 2. Great Expectations + Telegram bot

### Suites (`data_quality/dq/suites.py`)
69 expectations across 5 datasets, declared once and executed on **pandas** (bot / CLI) or **Spark** (Fabric `nb_30`):

| Dataset | Examples |
|---|---|
| `taxi_trips` | non-null keys · fare $0–500 (99.9 %) · drop-off after pick-up · valid zone ids and payment codes · **mean fare**, **median distance**, **duration quartiles**, **stdev of total** · uniqueness of pickup timestamps |
| `air_quality` | pollutant code set · 0–500 µg/m³ · one row per sensor-day · mean PM2.5 2–35 (row condition `parameter == pm25`) · freshness ≤ 7 days |
| `fx_rates` | no gaps · unique dates · 0.8–1.6 USD/EUR · day-over-day move < 3 % · volatility · freshness ≤ 5 days |
| `gdp` | country set · year range · unique country-year · ≥ 90 % reported (warning) · YoY growth ±30 % |
| `weather` | non-null core columns · physical ranges · unique hour · mean and stdev of temperature (stuck-sensor check) · precipitation quantiles · freshness |

Each check has a **category** (schema, completeness, validity, uniqueness, distribution, freshness, volume) and a
**severity**: `error` fails the dataset, `warning` is reported only.

Run against the public sample, the raw TLC month surfaces real issues: about 0.4 % negative fares and totals,
about 1.3 % trips with drop-off not after pick-up, about 2.2 % trips under 1 minute, and about 31 % missing
passenger counts (warning). These are exactly what `nb_10_silver_taxi` quarantines. See
[`examples/sample_dq_report.html`](examples/sample_dq_report.html).

### Data sources for the checks (`DQ_SOURCE`)
* `sample`: no Fabric needed. Downloads the newest TLC month and calls OpenAQ (needs `OPENAQ_API_KEY`),
  ECB, World Bank and Open-Meteo.
* `fabric`: reads the Silver Delta tables from OneLake. For taxi trips, only the newest month's partition.
* `DQ_WEATHER_FROM_TSDB=true`: validates the TimescaleDB table written by `weather_sync`.

### Telegram setup (2 minutes)
1. In Telegram, open **@BotFather** → `/newbot` → choose a name → copy the token into `.env` as `TELEGRAM_BOT_TOKEN`.
2. Run `docker compose --profile bot up -d --build`, then send `/start` to your bot. It replies with your **chat id**.
3. Put that id in `TELEGRAM_ALLOWED_CHAT_IDS` (and `TELEGRAM_CHAT_IDS` for `run_dq.py --notify`). Then run
   `docker compose --profile bot up -d` again.

### Using the bot
| Command / button | Result |
|---|---|
| `/start` | menu with buttons: *Run all checks*, one per dataset, *Last report*, *Daily report* |
| `/check` | all datasets. A "⏳ Running N expectations…" message, then ✅/❌ summary with failing checks and observed values, then `dq_report_….html` attached |
| `/check taxi_trips fx_rates` | selected datasets only |
| `/datasets` | datasets, number of expectations, categories |
| `/last` | re-sends the latest summary and report |
| `/subscribe 07:30` · `/unsubscribe` | daily scheduled report (UTC). Persisted across restarts |

Runs are serialised (one at a time), executed off the event loop, and restricted to allowed chats.
Results are also written to `dq_runs` / `dq_expectation_results`, which feed the Grafana **Data Quality** dashboard.

### Other triggers
* CLI: `python run_dq.py [datasets…] [--source fabric] [--notify] [--fail-on-error]` (exit code 1 for CI).
* Inside Fabric: `nb_30_data_quality_gx` runs in `pl_master_medallion` after Gold, writes `lh_gold.dq_runs`,
  and sends the same Telegram message when `telegram_bot_token` / `telegram_chat_id` are passed.
