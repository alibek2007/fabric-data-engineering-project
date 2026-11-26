// =====================================================================================
// Dataflow Gen2: df_weather  →  lh_bronze.bronze_weather_hourly   (destination: APPEND)
// -------------------------------------------------------------------------------------
// Open-Meteo Historical Weather API (ERA5 reanalysis), hourly, UTC, no API key needed.
// The response stores each variable as a parallel array → Table.FromColumns zips them.
// Parameter: IncrementalDays (Number) — e.g. 1000 for the first load, then 10.
// =====================================================================================
let
    RunTs = DateTimeZone.RemoveZone(DateTimeZone.UtcNow()),
    Today = DateTime.Date(RunTs),
    StartDate = Date.ToText(Date.AddDays(Today, -IncrementalDays), "yyyy-MM-dd"),
    EndDate = Date.ToText(Date.AddDays(Today, -2), "yyyy-MM-dd"),     // archive lags ~2-5 days
    LocationName = "NYC Central Park", Latitude = 40.7789, Longitude = -73.9692,
    Vars = {"temperature_2m", "relative_humidity_2m", "dew_point_2m", "apparent_temperature",
            "precipitation", "rain", "snowfall", "weather_code", "cloud_cover",
            "wind_speed_10m", "wind_gusts_10m", "wind_direction_10m", "surface_pressure"},
    Source = Json.Document(Web.Contents("https://archive-api.open-meteo.com", [
        RelativePath = "v1/archive",
        Query = [latitude = Number.ToText(Latitude, "0.0000", "en-US"),
                 longitude = Number.ToText(Longitude, "0.0000", "en-US"),
                 start_date = StartDate, end_date = EndDate,
                 hourly = Text.Combine(Vars, ","), timezone = "GMT", wind_speed_unit = "kmh"]
    ])),
    Hourly = Source[hourly],
    AsTable = Table.FromColumns(
        List.Transform({"time"} & Vars, each Record.Field(Hourly, _)),
        {"time_utc"} & Vars),
    WithLoc = Table.AddColumn(Table.AddColumn(Table.AddColumn(AsTable,
        "location_name", each LocationName), "latitude", each Latitude), "longitude", each Longitude),
    WithIngest = Table.AddColumn(WithLoc, "ingested_at", each RunTs),
    Ordered = Table.SelectColumns(WithIngest, {"location_name", "latitude", "longitude", "time_utc"} & Vars & {"ingested_at"}),
    Typed = Table.TransformColumnTypes(Ordered,
        {{"location_name", type text}, {"latitude", type number}, {"longitude", type number},
         {"time_utc", type text}, {"ingested_at", type datetime}}
        & List.Transform(Vars, each {_, type number}))
in
    Typed
