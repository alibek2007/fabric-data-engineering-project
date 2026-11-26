// =====================================================================================
// Dataflow Gen2: df_openaq  →  lh_bronze.bronze_openaq_daily   (destination: APPEND)
// -------------------------------------------------------------------------------------
// OpenAQ v3: GET /v3/locations (stations within 25 km of Manhattan) → their sensors →
// GET /v3/sensors/{id}/days (daily aggregates). Every endpoint is paged with limit=1000 & page=N.
//
// Create two parameters in the dataflow first (Home → Manage parameters):
//   OpenAQApiKey     Text    (free key from https://explore.openaq.org/register)
//   IncrementalDays  Number  (e.g. 700 for the first full load, then 10 for daily refresh)
// Then: New query → Blank query → Advanced editor → paste everything below.
// Data destination: Lakehouse lh_bronze, table bronze_openaq_daily, update method = Append,
// column mapping = "Use automatic settings" OFF and types exactly as typed at the end.
// Web.Contents uses a static base URL + RelativePath/Query so the query is refreshable in the service.
// =====================================================================================
let
    BaseUrl = "https://api.openaq.org",
    Parameters = {"pm25", "no2", "o3", "pm10", "co", "so2"},
    RunTs = DateTimeZone.RemoveZone(DateTimeZone.UtcNow()),
    Today = DateTime.Date(DateTimeZone.RemoveZone(DateTimeZone.UtcNow())),
    DateFrom = Date.ToText(Date.AddDays(Today, -IncrementalDays), "yyyy-MM-dd"),
    DateTo = Date.ToText(Today, "yyyy-MM-dd"),

    // one page of results (list of records)
    GetPage = (relPath as text, query as record, page as number) as list =>
        let
            Response = Web.Contents(BaseUrl, [
                RelativePath = relPath,
                Query = Record.Combine({query, [limit = "1000", page = Number.ToText(page)]}),
                Headers = [#"X-API-Key" = OpenAQApiKey, Accept = "application/json"]
            ]),
            // throttle: free tier allows 60 requests / minute
            Delayed = Function.InvokeAfter(() => Json.Document(Response), #duration(0, 0, 0, 1.1))
        in
            Delayed[results],

    // follow page=1,2,… until a page returns fewer than 1000 rows
    GetAll = (relPath as text, query as record) as list =>
        let
            Pages = List.Generate(
                () => [Page = 1, Results = GetPage(relPath, query, 1)],
                each [Results] <> null,
                each [Page = [Page] + 1,
                      Results = if List.Count([Results]) < 1000 then null else GetPage(relPath, query, [Page] + 1)],
                each [Results])
        in
            List.Combine(Pages),

    Locations = GetAll("v3/locations", [coordinates = "40.7831,-73.9712", radius = "25000"]),
    LocTable = Table.FromList(Locations, Splitter.SplitByNothing(), {"loc"}),
    LocCols = Table.ExpandRecordColumn(LocTable, "loc",
        {"id", "name", "locality", "coordinates", "sensors"},
        {"location_id", "location_name", "locality", "coordinates", "sensors"}),
    Coords = Table.ExpandRecordColumn(LocCols, "coordinates", {"latitude", "longitude"}),
    SensorRows = Table.ExpandListColumn(Coords, "sensors"),
    SensorCols = Table.ExpandRecordColumn(SensorRows, "sensors", {"id", "parameter"}, {"sensor_id", "parameter_rec"}),
    ParamCols = Table.ExpandRecordColumn(SensorCols, "parameter_rec", {"name", "units"}, {"parameter", "units"}),
    Wanted = Table.SelectRows(ParamCols, each List.Contains(Parameters, [parameter])),

    WithDays = Table.AddColumn(Wanted, "days", each
        GetAll("v3/sensors/" & Number.ToText([sensor_id]) & "/days", [date_from = DateFrom, date_to = DateTo])),
    DayRows = Table.ExpandListColumn(WithDays, "days"),
    NonEmpty = Table.SelectRows(DayRows, each [days] <> null),
    DayCols = Table.ExpandRecordColumn(NonEmpty, "days", {"value", "period", "summary", "coverage"}),
    PeriodCols = Table.ExpandRecordColumn(DayCols, "period", {"datetimeFrom"}),
    DtCols = Table.ExpandRecordColumn(PeriodCols, "datetimeFrom", {"utc", "local"},
        {"datetime_from_utc", "datetime_from_local"}),
    SummaryCols = Table.ExpandRecordColumn(DtCols, "summary", {"min", "max", "median"},
        {"summary_min", "summary_max", "summary_median"}),
    CoverageCols = Table.ExpandRecordColumn(SummaryCols, "coverage", {"observedCount", "percentComplete"},
        {"observed_count", "percent_complete"}),
    WithIngest = Table.AddColumn(CoverageCols, "ingested_at", each RunTs),

    Ordered = Table.SelectColumns(WithIngest, {
        "location_id", "location_name", "locality", "latitude", "longitude", "sensor_id", "parameter", "units",
        "datetime_from_utc", "datetime_from_local", "value", "summary_min", "summary_max", "summary_median",
        "observed_count", "percent_complete", "ingested_at"}),
    Typed = Table.TransformColumnTypes(Ordered, {
        {"location_id", Int64.Type}, {"location_name", type text}, {"locality", type text},
        {"latitude", type number}, {"longitude", type number}, {"sensor_id", Int64.Type},
        {"parameter", type text}, {"units", type text},
        {"datetime_from_utc", type text}, {"datetime_from_local", type text},
        {"value", type number}, {"summary_min", type number}, {"summary_max", type number},
        {"summary_median", type number}, {"observed_count", Int64.Type}, {"percent_complete", type number},
        {"ingested_at", type datetime}})
in
    Typed
