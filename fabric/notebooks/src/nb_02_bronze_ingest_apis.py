# %% [markdown]
# # nb_02_bronze_ingest_apis — OpenAQ, World Bank, ECB, Open-Meteo → Bronze
#
# **Primary path:** Dataflows Gen2 (`fabric/dataflows/*.pq`). This notebook produces the
# *same* Bronze tables with the *same* schemas, so Silver works no matter which path ran.
# It also keeps a copy of every raw API response in `Files/bronze/<source>/…` (immutable landing zone).
#
# | Bronze table | Source | Load type |
# |---|---|---|
# | `bronze_openaq_daily` | OpenAQ v3 `/locations` + `/sensors/{id}/days` (paged, limit 1000) | append |
# | `bronze_worldbank_gdp` | World Bank `NY.GDP.MKTP.CD` JSON | append |
# | `bronze_ecb_fx` | ECB `EXR/D.USD.EUR.SP00.A` CSV | append |
# | `bronze_weather_hourly` | Open-Meteo archive (ERA5) hourly | append |
#
# Duplicates across runs are expected — Silver de-duplicates on business keys.

# %% [parameters]
sources = "openaq,worldbank,ecb,weather"   # comma separated subset
history_start = "2024-01-01"               # first date for a full load
incremental_days = 10                      # re-load this many trailing days when the table exists
openaq_api_key = ""                        # leave empty to read from Key Vault below
key_vault_url = ""                         # e.g. https://kv-fabric-project.vault.azure.net/
openaq_secret_name = "openaq-api-key"
nyc_radius_m = 25000                       # OpenAQ station search radius around Manhattan

# %%
%run nb_00_config

# %%
import time
import io
import csv
from datetime import timedelta
import requests

SESSION = requests.Session()
SESSION.headers["User-Agent"] = "fabric-learning-project/1.0"
run_ts = datetime.now(timezone.utc)
run_tag = run_ts.strftime("%Y%m%dT%H%M%SZ")
selected = {s.strip() for s in sources.split(",") if s.strip()}


def get_json(url, params=None, headers=None, retries=5):
    for attempt in range(retries):
        try:
            r = SESSION.get(url, params=params, headers=headers, timeout=180)
        except (requests.Timeout, requests.ConnectionError) as exc:  # slow/flaky public APIs
            if attempt == retries - 1:
                raise
            log(f"{type(exc).__name__} on {url} – retrying in {2 ** (attempt + 2)}s")
            time.sleep(2 ** (attempt + 2))
            continue
        if r.status_code == 429 or r.status_code >= 500:       # rate limit / transient
            wait = int(r.headers.get("Retry-After", 2 ** attempt))
            log(f"HTTP {r.status_code} on {url} – retrying in {wait}s")
            time.sleep(wait)
            continue
        r.raise_for_status()
        return r.json()
    r.raise_for_status()


def fnum(v):
    """API numbers arrive as int or float (or null); Spark schemas need floats."""
    return None if v is None else float(v)


def land_raw(source: str, name: str, payload) -> None:
    """Persist the raw response (JSON/CSV text) in the Bronze Files area."""
    text = payload if isinstance(payload, str) else json.dumps(payload)
    ext = "csv" if isinstance(payload, str) else "json"
    notebookutils.fs.put(files_path(LH_BRONZE, f"bronze/{source}/run={run_tag}/{name}.{ext}"), text, True)


def window_start(table: str, ts_col: str) -> str:
    """Full load from history_start, or trailing window when the table already exists."""
    if not table_exists(LH_BRONZE, table):
        return history_start
    latest = read_table(LH_BRONZE, table).agg(F.max(F.substring(ts_col, 1, 10))).first()[0]
    if not latest:
        return history_start
    return str(date.fromisoformat(latest) - timedelta(days=int(incremental_days)))

# %% [markdown]
# ## OpenAQ (air quality)

# %%
OPENAQ_SCHEMA = T.StructType([
    T.StructField("location_id", T.LongType()), T.StructField("location_name", T.StringType()),
    T.StructField("locality", T.StringType()), T.StructField("latitude", T.DoubleType()),
    T.StructField("longitude", T.DoubleType()), T.StructField("sensor_id", T.LongType()),
    T.StructField("parameter", T.StringType()), T.StructField("units", T.StringType()),
    T.StructField("datetime_from_utc", T.StringType()), T.StructField("datetime_from_local", T.StringType()),
    T.StructField("value", T.DoubleType()), T.StructField("summary_min", T.DoubleType()),
    T.StructField("summary_max", T.DoubleType()), T.StructField("summary_median", T.DoubleType()),
    T.StructField("observed_count", T.LongType()), T.StructField("percent_complete", T.DoubleType()),
])


def openaq_paged(path, params, headers):
    page, rows = 1, []
    while True:
        body = get_json(f"https://api.openaq.org/v3/{path}", {**params, "limit": 1000, "page": page}, headers)
        results = body.get("results", [])
        rows.extend(results)
        if len(results) < 1000:
            return rows
        page += 1
        time.sleep(0.25)                      # stay well below the 60 req/min free tier


def ingest_openaq():
    key = openaq_api_key or (notebookutils.credentials.getSecret(key_vault_url, openaq_secret_name)
                             if key_vault_url else "")
    if not key:
        raise ValueError("OpenAQ v3 needs an API key: set openaq_api_key or key_vault_url")
    headers = {"X-API-Key": key}
    lat, lon = BOROUGH_CENTROIDS["Manhattan"]
    locations = openaq_paged("locations", {"coordinates": f"{lat},{lon}", "radius": nyc_radius_m}, headers)
    land_raw("openaq", "locations", locations)
    date_from = window_start("bronze_openaq_daily", "datetime_from_utc")
    date_to = str(date.today())
    log(f"OpenAQ: {len(locations)} locations, window {date_from} → {date_to}")

    rows = []
    for loc in locations:
        for sensor in loc.get("sensors", []):
            param = sensor["parameter"]["name"]
            if param not in PM_PARAMETERS:
                continue
            days = openaq_paged(f"sensors/{sensor['id']}/days",
                                {"date_from": date_from, "date_to": date_to}, headers)
            land_raw("openaq", f"sensor_{sensor['id']}_days", days)
            for d in days:
                summ, cov, period = d.get("summary") or {}, d.get("coverage") or {}, d.get("period") or {}
                dt_from = period.get("datetimeFrom") or {}
                coords = loc.get("coordinates") or {}
                rows.append((
                    loc["id"], loc.get("name"), loc.get("locality"),
                    fnum(coords.get("latitude")), fnum(coords.get("longitude")),
                    sensor["id"], param, sensor["parameter"].get("units"),
                    dt_from.get("utc"), dt_from.get("local"), fnum(d.get("value")),
                    fnum(summ.get("min")), fnum(summ.get("max")), fnum(summ.get("median")),
                    cov.get("observedCount"), fnum(cov.get("percentComplete")),
                ))
    df =spark.createDataFrame(rows, OPENAQ_SCHEMA).withColumn("ingested_at", F.lit(run_ts).cast("timestamp"))
    write_table(df, LH_BRONZE, "bronze_openaq_daily", mode="append")
    return df.count()

# %% [markdown]
# ## World Bank GDP & ECB FX (economy)

# %%
GDP_COUNTRIES = "USA;EMU;DEU;GBR;CHN;JPN"


def ingest_worldbank():
    url = f"https://api.worldbank.org/v2/country/{GDP_COUNTRIES}/indicator/NY.GDP.MKTP.CD"
    meta, records = get_json(url, {"format": "json", "per_page": 20000, "date": f"2000:{date.today().year}"})
    land_raw("worldbank", "gdp", [meta, records])
    rows = [(r["countryiso3code"], r["country"]["value"], r["indicator"]["id"], r["indicator"]["value"],
             r["date"], float(r["value"]) if r["value"] is not None else None) for r in records]
    schema = "country_iso3 string, country_name string, indicator_id string, indicator_name string, year string, value double"
    df = spark.createDataFrame(rows, schema).withColumn("ingested_at", F.lit(run_ts).cast("timestamp"))
    write_table(df, LH_BRONZE, "bronze_worldbank_gdp", mode="append")
    return df.count()


def ingest_ecb():
    start = window_start("bronze_ecb_fx", "time_period")
    r = SESSION.get("https://data-api.ecb.europa.eu/service/data/EXR/D.USD.EUR.SP00.A",
                    params={"format": "csvdata", "startPeriod": start}, timeout=120)
    r.raise_for_status()
    land_raw("ecb", "usd_eur", r.text)
    reader = csv.DictReader(io.StringIO(r.text))
    rows = [(x["TIME_PERIOD"], float(x["OBS_VALUE"]) if x["OBS_VALUE"] else None, x["CURRENCY"], x["CURRENCY_DENOM"])
            for x in reader]
    schema = "time_period string, obs_value double, currency string, currency_denom string"
    df = spark.createDataFrame(rows, schema).withColumn("ingested_at", F.lit(run_ts).cast("timestamp"))
    write_table(df, LH_BRONZE, "bronze_ecb_fx", mode="append")
    return df.count()

# %% [markdown]
# ## Open-Meteo hourly weather (extension dataset)

# %%
WEATHER_VARS = ["temperature_2m", "relative_humidity_2m", "dew_point_2m", "apparent_temperature",
                "precipitation", "rain", "snowfall", "weather_code", "cloud_cover",
                "wind_speed_10m", "wind_gusts_10m", "wind_direction_10m", "surface_pressure"]


def ingest_weather():
    start = window_start("bronze_weather_hourly", "time_utc")
    end = str(date.today() - timedelta(days=2))          # ERA5 archive lags a few days
    rows = []
    for loc in WEATHER_LOCATIONS:
        chunk_start = date.fromisoformat(start)
        while chunk_start <= date.fromisoformat(end):         # 90-day requests: the archive API
            chunk_end = min(chunk_start + timedelta(days=89), date.fromisoformat(end))  # times out on years
            body = get_json("https://archive-api.open-meteo.com/v1/archive", {
                "latitude": loc["latitude"], "longitude": loc["longitude"],
                "start_date": str(chunk_start), "end_date": str(chunk_end),
                "hourly": ",".join(WEATHER_VARS), "timezone": "GMT", "wind_speed_unit": "kmh",
            })
            land_raw("open_meteo", f"{loc['location_name'].replace(' ', '_').lower()}_{chunk_start}", body)
            h = body["hourly"]
            for i, t in enumerate(h["time"]):
                rows.append((loc["location_name"], float(loc["latitude"]), float(loc["longitude"]), t,
                             *[None if h[v][i] is None else float(h[v][i]) for v in WEATHER_VARS]))
            chunk_start = chunk_end + timedelta(days=1)
    schema = "location_name string, latitude double, longitude double, time_utc string, " + \
             ", ".join(f"{v} double" for v in WEATHER_VARS)
    df = spark.createDataFrame(rows, schema).withColumn("ingested_at", F.lit(run_ts).cast("timestamp"))
    write_table(df, LH_BRONZE, "bronze_weather_hourly", mode="append")
    return df.count()

# %%
jobs = {"openaq": ingest_openaq, "worldbank": ingest_worldbank, "ecb": ingest_ecb, "weather": ingest_weather}
summary, failures = {}, {}
for name, fn in jobs.items():
    if name not in selected:
        continue
    try:
        summary[name] = fn()
        log(f"{name}: {summary[name]} rows appended")
    except Exception as exc:                          # keep going, report at the end
        failures[name] = traceback.format_exc()[-1500:]
        log(f"{name} FAILED: {exc!r}")

print(json.dumps({"rows": summary, "failures": failures}, indent=2))
if failures:
    raise RuntimeError(f"Bronze API ingestion failed: {json.dumps(failures, indent=2)}")
notebookutils.notebook.exit(json.dumps(summary))
