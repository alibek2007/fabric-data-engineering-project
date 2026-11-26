# Fabric setup guide (step by step)

Prerequisites: a Fabric capacity (F2+ or a Fabric trial) and permission to create a workspace.
A free OpenAQ API key (<https://explore.openaq.org/register>) is needed for air-quality data.

## 0. Automated alternative (what was used for the live workspace)

```powershell
python tools/deploy_fabric.py --workspace <id>                       # lakehouses, warehouse, notebooks
python tools/run_fabric_notebooks.py --workspace <id> nb_01_bronze_ingest_taxi -p start_month=2025-06
python tools/run_fabric_notebooks.py --workspace <id> nb_02_bronze_ingest_apis -p sources=worldbank,ecb,weather -p history_start=2025-01-01
python tools/run_fabric_notebooks.py --workspace <id> nb_10_silver_taxi nb_12_silver_economy nb_13_silver_weather nb_20_gold_model
python tools/run_warehouse_sql.py --workspace <id> fabric/warehouse/01_create_star_schema.sql fabric/warehouse/02_usp_load_star_schema.sql fabric/warehouse/03_reporting_views.sql
python tools/run_warehouse_sql.py --workspace <id> --query "EXEC dbo.usp_load_star_schema"
python tools/run_fabric_notebooks.py --workspace <id> nb_40_visualizations
```
All tools sign in through the browser once (Entra ID) and reuse the cached token afterwards. A failing notebook
writes its traceback to `lh_bronze/Files/_logs/`, and `run_fabric_notebooks.py` prints it. `tools/livy_exec.py` runs
ad-hoc PySpark in a Fabric session for debugging.

## 1. Workspace and items

1. **Workspaces → New workspace** `fabric-mobility-aq` (license mode: Trial / Fabric capacity).
2. Create **three lakehouses**: `lh_bronze`, `lh_silver`, `lh_gold`.
   Leave *Lakehouse schemas* **off**: the notebooks address tables as `Tables/<name>`.
3. Create a **Warehouse** `wh_analytics`.
4. (Recommended) **New → Environment** `env_dq` → *Public libraries* → add `great_expectations==1.25.0` → **Publish**.

## 2. Notebooks

1. Build the `.ipynb` files (already in the repo; rebuild after editing sources):
   ```powershell
   python tools/build_notebooks.py
   ```
2. Workspace → **Import → Notebook → From this computer** → select all `fabric/notebooks/*.ipynb`.
3. Open each notebook once and **attach `lh_silver` as the default lakehouse** (the notebooks use explicit
   OneLake paths, but Fabric requires a default lakehouse for Spark sessions).
4. `nb_30_data_quality_gx`: select environment `env_dq`. Upload the folder `integrations/data_quality/dq`
   to **lh_gold → Files → code/** (*Upload → Upload folder*), so the path is `Files/code/dq/suites.py`.

| Notebook | Layer | Role |
|---|---|---|
| `nb_00_config` | – | shared config and helpers, `%run` by every notebook |
| `nb_01_bronze_ingest_taxi` | Bronze | historical backfill / fallback for the Copy pipeline |
| `nb_02_bronze_ingest_apis` | Bronze | fallback for the four Dataflows (same output schema) |
| `nb_10_silver_taxi` | Silver | canonical schema, business-rule quarantine, dedupe, time features |
| `nb_11_silver_air_quality` | Silver | dedupe, unit normalisation, borough mapping, AQI category |
| `nb_12_silver_economy` | Silver | FX calendar forward-fill, GDP growth |
| `nb_13_silver_weather` | Silver | local time, weather features |
| `nb_20_gold_model` | Gold | dims, facts, enriched weather, correlation marts |
| `nb_30_data_quality_gx` | Quality | Great Expectations on Silver → `dq_runs`, HTML report, Telegram |
| `nb_40_visualizations` | Presentation | four notebook dashboards |

**First (historical) load:** run `nb_01_bronze_ingest_taxi` with `start_month = "2024-01"`, which downloads
about 20 files of 50–70 MB each. Then run `nb_02_bronze_ingest_apis` with `history_start = "2024-01-01"` and
your OpenAQ key, or run the Dataflows with `IncrementalDays = 1000`.

## 3. Dataflows Gen2 (Bronze API ingestion)

For each file in `fabric/dataflows/`:

1. **New → Dataflow Gen2** named like the file (`df_openaq`, `df_worldbank_gdp`, `df_ecb_fx`, `df_weather`).
2. **Home → Manage parameters → New**:
   * `IncrementalDays`, type *Decimal number*, value `1000` for the first run, then `10`.
   * `df_openaq` only: `OpenAQApiKey`, type *Text*.
3. **Get data → Blank query → Advanced editor**: paste the file content and rename the query to the bronze table name.
4. Connection prompts: *Anonymous* for all four hosts. For OpenAQ the key travels in the header, so
   choose *Anonymous* and *Skip test connection* if it is offered.
5. **Data destination → Lakehouse → lh_bronze → New table** `bronze_openaq_daily` / `bronze_worldbank_gdp` /
   `bronze_ecb_fx` / `bronze_weather_hourly`. Set the update method to **Append**, turn off
   *Use automatic settings*, and keep the column types as defined by the query.
6. **Publish**, then refresh once.

> OpenAQ free tier: 60 requests/min. The query waits 1.1 s between pages. With ~15 NYC stations ×
> 3 pollutants a refresh takes about 1–2 minutes.

## 4. Pipelines

The JSON in `fabric/pipelines/` is the full definition. Every tenant has different item ids, so create the
pipeline in the UI and then paste the JSON through **View → Edit JSON code** (`{}` button), replacing
each `<<PLACEHOLDER>>`.

### `pl_ingest_nyc_taxi`
1. **New → Data pipeline** `pl_ingest_nyc_taxi`. Parameters: `dataset` (String, `yellow`), `lagMonths`
   (Int, `2`), `monthsToLoad` (Int, `3`). Variable: `skippedMonths` (Array).
2. **ForEach** `ForEach_Month`, items:
   `@range(pipeline().parameters.lagMonths, pipeline().parameters.monthsToLoad)`, *Sequential* off, batch 4.
3. Inside it, add a **Copy data** activity:
   * Source: *HTTP* connection with base URL `https://d37ci6vzurychx.cloudfront.net/` (Anonymous),
     relative URL
     `@concat('trip-data/', pipeline().parameters.dataset, '_tripdata_', subtractFromTime(startOfMonth(utcNow()), item(), 'Month', 'yyyy-MM'), '.parquet')`,
     file format **Binary**.
   * Destination: Lakehouse `lh_bronze` → Files, folder
     `@concat('bronze/nyc_taxi/', pipeline().parameters.dataset, '/year=', subtractFromTime(startOfMonth(utcNow()), item(), 'Month', 'yyyy'))`,
     file name `@concat(pipeline().parameters.dataset, '_tripdata_', subtractFromTime(startOfMonth(utcNow()), item(), 'Month', 'yyyy-MM'), '.parquet')`, Binary.
   * Add an **Append variable** `skippedMonths` on the Copy activity's **On fail** path. This is the
     try/catch pattern: a month TLC has not published yet does not fail the run.
4. Outside the loop, add a **Copy** of `misc/taxi_zone_lookup.csv` to `bronze/nyc_taxi/reference/taxi_zone_lookup.csv`.

### `pl_master_medallion`
Activities and dependencies follow `pl_master_medallion.json`:
`Invoke pipeline (taxi)` and the 4 `Dataflow` activities run in parallel → the 4 Silver notebooks →
`Gold_Model` → `Stored procedure (wh_analytics, dbo.usp_load_star_schema)` and `Data_Quality_GX`.
`Notify_Failure_Telegram` is an optional Web activity on the failure path.

**Schedule:** *Run → Schedule* → daily 06:00. TLC files arrive monthly, but OpenAQ, ECB and weather change daily.

## 5. Warehouse

Open `wh_analytics` → **New SQL query** and run these in order:

1. `fabric/warehouse/01_create_star_schema.sql`
2. `fabric/warehouse/02_usp_load_star_schema.sql`, then `EXEC dbo.usp_load_star_schema;` (the pipeline does this later)
3. `fabric/warehouse/03_reporting_views.sql`
4. (optional) `fabric/warehouse/04_row_level_security.sql`, after replacing the example UPNs
5. `fabric/warehouse/05_analytical_questions.sql`: the answers to the four key questions

The procedure reads `lh_gold.dbo.*` through cross-database queries, so the warehouse and the lakehouse must be
in the **same workspace**.

## 6. Reporting

* **Notebook dashboards:** run `nb_40_visualizations`.
* **Power BI:** in `wh_analytics` choose **New semantic model** and pick the facts, dimensions and views. Set
  relationships as in [lineage.md](lineage.md#star-schema), add the measures from
  `fabric/powerbi/measures.dax`, then build the four pages described in `fabric/powerbi/report_pages.md`.

## 7. Governance

See [governance.md](governance.md): Purview lineage view, RLS roles, refresh schedules, monitoring hub alerts,
sensitivity labels and the service principal for external integrations.

## Troubleshooting

| Symptom | Fix |
|---|---|
| `notebookutils` / `trident.workspace.id` not found | Run notebooks in Fabric, not locally; attach a default lakehouse |
| Copy activity 403 for the newest month | Expected (TLC ~2-month lag). Recorded in `skippedMonths`; raise `lagMonths` |
| OpenAQ HTTP 401 | Missing or invalid `OpenAQApiKey` / `openaq_api_key` |
| OpenAQ HTTP 429 | Free-tier rate limit. Re-run later or lower `nyc_radius_m` |
| Stored procedure: invalid object `lh_gold.dbo.…` | Run `nb_20_gold_model` first; lakehouse and warehouse must share the workspace |
| Stored procedure: invalid object `lh_gold.dbo.gold_*` right after `nb_20` | The lakehouse SQL endpoint syncs new tables with a delay. Open `lh_gold` → SQL endpoint → **Refresh**, or call `POST /v1/workspaces/{ws}/sqlEndpoints/{id}/refreshMetadata` |
| OneLake `400 Bad Request` on `abfss://<workspace-guid>@…/lh_x.Lakehouse/…` | OneLake rejects mixed addressing. Use GUIDs for both workspace and item, or names for both. `nb_00_config` resolves lakehouse GUIDs automatically |
| `%pip` fails in a pipeline run | Use environment `env_dq`, or pass notebook parameter `_inlineInstallationEnabled = True` |
