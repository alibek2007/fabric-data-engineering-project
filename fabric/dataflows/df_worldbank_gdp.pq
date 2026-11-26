// =====================================================================================
// Dataflow Gen2: df_worldbank_gdp  →  lh_bronze.bronze_worldbank_gdp   (destination: APPEND)
// -------------------------------------------------------------------------------------
// World Bank API v2, indicator NY.GDP.MKTP.CD (GDP, current US$), JSON.
// Response shape: [ {page meta}, [ {indicator, country, countryiso3code, date, value, …}, … ] ]
// per_page=20000 returns everything in one page (≈ 6 countries × 27 years).
// =====================================================================================
let
    RunTs = DateTimeZone.RemoveZone(DateTimeZone.UtcNow()),
    ThisYear = Date.Year(DateTime.Date(RunTs)),
    Source = Json.Document(Web.Contents("https://api.worldbank.org", [
        RelativePath = "v2/country/USA;EMU;DEU;GBR;CHN;JPN/indicator/NY.GDP.MKTP.CD",
        Query = [format = "json", per_page = "20000", date = "2000:" & Number.ToText(ThisYear)]
    ])),
    Records = Source{1},
    AsTable = Table.FromList(Records, Splitter.SplitByNothing(), {"r"}),
    Cols = Table.ExpandRecordColumn(AsTable, "r", {"countryiso3code", "country", "indicator", "date", "value"},
        {"country_iso3", "country", "indicator", "year", "value"}),
    Country = Table.ExpandRecordColumn(Cols, "country", {"value"}, {"country_name"}),
    Indicator = Table.ExpandRecordColumn(Country, "indicator", {"id", "value"}, {"indicator_id", "indicator_name"}),
    WithIngest = Table.AddColumn(Indicator, "ingested_at", each RunTs),
    Ordered = Table.SelectColumns(WithIngest,
        {"country_iso3", "country_name", "indicator_id", "indicator_name", "year", "value", "ingested_at"}),
    Typed = Table.TransformColumnTypes(Ordered, {
        {"country_iso3", type text}, {"country_name", type text}, {"indicator_id", type text},
        {"indicator_name", type text}, {"year", type text}, {"value", type number}, {"ingested_at", type datetime}})
in
    Typed
