// =====================================================================================
// Dataflow Gen2: df_ecb_fx  →  lh_bronze.bronze_ecb_fx   (destination: APPEND)
// -------------------------------------------------------------------------------------
// ECB Data Portal, series EXR.D.USD.EUR.SP00.A (daily USD per 1 EUR reference rate), CSV.
// Parameter: IncrementalDays (Number) — e.g. 1000 for the first load, then 10.
// =====================================================================================
let
    RunTs = DateTimeZone.RemoveZone(DateTimeZone.UtcNow()),
    StartPeriod = Date.ToText(Date.AddDays(DateTime.Date(RunTs), -IncrementalDays), "yyyy-MM-dd"),
    Source = Csv.Document(
        Web.Contents("https://data-api.ecb.europa.eu", [
            RelativePath = "service/data/EXR/D.USD.EUR.SP00.A",
            Query = [format = "csvdata", startPeriod = StartPeriod]
        ]),
        [Delimiter = ",", Encoding = 65001, QuoteStyle = QuoteStyle.Csv]),
    Promoted = Table.PromoteHeaders(Source, [PromoteAllScalars = true]),
    Selected = Table.SelectColumns(Promoted, {"TIME_PERIOD", "OBS_VALUE", "CURRENCY", "CURRENCY_DENOM"}),
    Renamed = Table.RenameColumns(Selected, {
        {"TIME_PERIOD", "time_period"}, {"OBS_VALUE", "obs_value"},
        {"CURRENCY", "currency"}, {"CURRENCY_DENOM", "currency_denom"}}),
    // OBS_VALUE uses '.' as decimal separator → parse with en-US culture regardless of tenant locale
    Typed = Table.TransformColumnTypes(Renamed, {
        {"time_period", type text}, {"obs_value", type number},
        {"currency", type text}, {"currency_denom", type text}}, "en-US"),
    WithIngest = Table.AddColumn(Typed, "ingested_at", each RunTs, type datetime)
in
    WithIngest
