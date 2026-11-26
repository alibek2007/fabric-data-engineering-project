/* =====================================================================================
   dbo.usp_load_star_schema — reload the star schema from the Gold lakehouse
   -------------------------------------------------------------------------------------
   Uses cross-database queries (three-part names) against the SQL analytics endpoint of
   lh_gold in the same workspace. One transaction → reports never see a half-loaded model.
   Called by pipeline activity "Load_Warehouse_Star_Schema".
   ===================================================================================== */
CREATE OR ALTER PROCEDURE dbo.usp_load_star_schema
AS
BEGIN
    SET NOCOUNT ON;
    DECLARE @LoadId varchar(36) = CONVERT(varchar(36), NEWID());
    DECLARE @Now datetime2(6) = SYSUTCDATETIME();

    BEGIN TRANSACTION;

    /* ---------- DimDate ---------- */
    DELETE FROM dbo.DimDate;
    INSERT INTO dbo.DimDate
    SELECT date_key, [date], CAST([year] AS smallint), CAST([quarter] AS smallint), CAST([month] AS smallint),
           month_name, year_month, CAST([day] AS smallint), CAST(day_of_week AS smallint), day_name,
           CAST(week_of_year AS smallint), is_weekend, season
    FROM lh_gold.dbo.gold_dim_date;
    INSERT INTO dbo.LoadAudit SELECT @LoadId, 'DimDate', COUNT_BIG(*), @Now FROM dbo.DimDate;

    /* ---------- DimBorough (from zone lookup + AQ boroughs) ---------- */
    DELETE FROM dbo.DimBorough;
    -- the air-quality fact is optional (needs an OpenAQ key) → referenced through dynamic SQL only
    DECLARE @HasAirQuality bit = CASE WHEN EXISTS (
        SELECT 1 FROM lh_gold.sys.tables WHERE name = 'gold_fact_air_quality_daily') THEN 1 ELSE 0 END;
    IF @HasAirQuality = 1
        EXEC sp_executesql N'
        INSERT INTO dbo.DimBorough (BoroughKey, Borough)
        SELECT ROW_NUMBER() OVER (ORDER BY b.borough), b.borough
        FROM (SELECT DISTINCT borough FROM lh_gold.dbo.gold_dim_zone
              UNION
              SELECT DISTINCT borough FROM lh_gold.dbo.gold_fact_air_quality_daily WHERE borough IS NOT NULL) AS b;';
    ELSE
        INSERT INTO dbo.DimBorough (BoroughKey, Borough)
        SELECT ROW_NUMBER() OVER (ORDER BY b.borough), b.borough
        FROM (SELECT DISTINCT borough FROM lh_gold.dbo.gold_dim_zone) AS b;
    INSERT INTO dbo.LoadAudit SELECT @LoadId, 'DimBorough', COUNT_BIG(*), @Now FROM dbo.DimBorough;

    /* ---------- DimZone ---------- */
    DELETE FROM dbo.DimZone;
    INSERT INTO dbo.DimZone (ZoneKey, BoroughKey, Borough, Zone, ServiceZone, IsAirport)
    SELECT z.zone_key, b.BoroughKey, z.borough, z.zone, z.service_zone, COALESCE(z.is_airport, 0)
    FROM lh_gold.dbo.gold_dim_zone AS z
    JOIN dbo.DimBorough AS b ON b.Borough = z.borough;
    INSERT INTO dbo.LoadAudit SELECT @LoadId, 'DimZone', COUNT_BIG(*), @Now FROM dbo.DimZone;

    /* ---------- DimFX ---------- */
    DELETE FROM dbo.DimFX;
    INSERT INTO dbo.DimFX (DateKey, FxDate, UsdPerEur, EurPerUsd, UsdPerEur30dAvg, IsPublishedRate)
    SELECT date_key, fx_date, usd_per_eur, eur_per_usd, usd_per_eur_30d_avg, is_published_rate
    FROM lh_gold.dbo.gold_dim_fx;
    INSERT INTO dbo.LoadAudit SELECT @LoadId, 'DimFX', COUNT_BIG(*), @Now FROM dbo.DimFX;

    /* ---------- DimGDP ---------- */
    DELETE FROM dbo.DimGDP;
    INSERT INTO dbo.DimGDP (GdpKey, CountryIso3, CountryName, [Year], GdpUsd, GdpGrowthPct, IsReported)
    SELECT [year] * 1000 + DENSE_RANK() OVER (ORDER BY country_iso3),
           country_iso3, country_name, CAST([year] AS smallint), gdp_usd, gdp_growth_pct, is_reported
    FROM lh_gold.dbo.gold_dim_gdp;
    INSERT INTO dbo.LoadAudit SELECT @LoadId, 'DimGDP', COUNT_BIG(*), @Now FROM dbo.DimGDP;

    /* ---------- FactTaxiDaily ---------- */
    DELETE FROM dbo.FactTaxiDaily;
    INSERT INTO dbo.FactTaxiDaily
    SELECT date_key, zone_key, CAST(trip_count AS int), passenger_count, total_distance_mi, fare_amount_usd,
           tip_amount_usd, total_revenue_usd, total_revenue_eur, avg_duration_min, avg_distance_mi,
           CAST(card_trip_count AS int), CAST(airport_trip_count AS int),
           avg_revenue_per_trip_usd, avg_revenue_per_trip_eur
    FROM lh_gold.dbo.gold_fact_taxi_daily
    WHERE zone_key IN (SELECT ZoneKey FROM dbo.DimZone);
    INSERT INTO dbo.LoadAudit SELECT @LoadId, 'FactTaxiDaily', COUNT_BIG(*), @Now FROM dbo.FactTaxiDaily;

    /* ---------- FactAirQualityDaily ---------- */
    DELETE FROM dbo.FactAirQualityDaily;
    IF @HasAirQuality = 1
        EXEC sp_executesql N'
        INSERT INTO dbo.FactAirQualityDaily
        SELECT a.date_key, b.BoroughKey, p.PollutantKey, a.avg_value_ugm3, a.max_value_ugm3, a.min_value_ugm3,
               CAST(a.station_count AS int)
        FROM lh_gold.dbo.gold_fact_air_quality_daily AS a
        JOIN dbo.DimBorough   AS b ON b.Borough = a.borough
        JOIN dbo.DimPollutant AS p ON p.ParameterCode = a.parameter;';
    INSERT INTO dbo.LoadAudit SELECT @LoadId, 'FactAirQualityDaily', COUNT_BIG(*), @Now FROM dbo.FactAirQualityDaily;

    /* ---------- FactWeatherDaily ---------- */
    DELETE FROM dbo.FactWeatherDaily;
    INSERT INTO dbo.FactWeatherDaily
    SELECT date_key, avg_temperature_c, min_temperature_c, max_temperature_c, total_precipitation_mm,
           total_snowfall_cm, max_wind_gust_kmh, avg_humidity_pct, CAST(precipitation_hours AS int),
           CAST(severe_hours AS int), dominant_weather_category
    FROM lh_gold.dbo.gold_fact_weather_daily;
    INSERT INTO dbo.LoadAudit SELECT @LoadId, 'FactWeatherDaily', COUNT_BIG(*), @Now FROM dbo.FactWeatherDaily;

    COMMIT TRANSACTION;

    SELECT TableName, RowsLoaded FROM dbo.LoadAudit WHERE LoadId = @LoadId ORDER BY TableName;
END;
