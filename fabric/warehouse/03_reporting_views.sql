/* =====================================================================================
   Reporting views — the semantic layer used by Power BI (DirectQuery / Direct Lake on SQL)
   ===================================================================================== */

-- Daily city totals with FX, weather and GDP context (one row per day)
CREATE OR ALTER VIEW dbo.vw_taxi_daily_city AS
SELECT d.[Date], d.DateKey, d.YearMonth, d.[Year], d.DayName, d.IsWeekend, d.Season,
       SUM(f.TripCount)                                             AS Trips,
       SUM(f.TotalRevenueUsd)                                       AS RevenueUsd,
       SUM(f.TotalRevenueEur)                                       AS RevenueEur,
       SUM(f.TotalRevenueUsd) / NULLIF(SUM(f.TripCount), 0)         AS RevenuePerTripUsd,
       SUM(f.TotalRevenueEur) / NULLIF(SUM(f.TripCount), 0)         AS RevenuePerTripEur,
       SUM(f.FareAmountUsd)   / NULLIF(SUM(f.TripCount), 0)         AS AvgFareUsd,
       MAX(fx.UsdPerEur)                                            AS UsdPerEur,
       MAX(w.AvgTemperatureC)                                       AS AvgTemperatureC,
       MAX(w.TotalPrecipitationMm)                                  AS PrecipitationMm,
       MAX(w.DominantWeatherCategory)                               AS WeatherCategory,
       MAX(g.GdpUsd)                                                AS UsaGdpUsd
FROM dbo.FactTaxiDaily AS f
JOIN dbo.DimDate AS d          ON d.DateKey = f.DateKey
LEFT JOIN dbo.DimFX AS fx      ON fx.DateKey = f.DateKey
LEFT JOIN dbo.FactWeatherDaily AS w ON w.DateKey = f.DateKey
LEFT JOIN dbo.DimGDP AS g      ON g.[Year] = d.[Year] AND g.CountryIso3 = 'USA'
GROUP BY d.[Date], d.DateKey, d.YearMonth, d.[Year], d.DayName, d.IsWeekend, d.Season;
GO

-- Borough × day: taxi demand next to pollution (Q1/Q2)
CREATE OR ALTER VIEW dbo.vw_mobility_air_quality AS
WITH taxi AS (
    SELECT f.DateKey, z.BoroughKey, SUM(f.TripCount) AS Trips, SUM(f.TotalRevenueUsd) AS RevenueUsd
    FROM dbo.FactTaxiDaily AS f JOIN dbo.DimZone AS z ON z.ZoneKey = f.ZoneKey
    GROUP BY f.DateKey, z.BoroughKey
), aq AS (
    SELECT a.DateKey, a.BoroughKey,
           MAX(CASE WHEN p.ParameterCode = 'pm25' THEN a.AvgValueUgm3 END) AS Pm25Ugm3,
           MAX(CASE WHEN p.ParameterCode = 'no2'  THEN a.AvgValueUgm3 END) AS No2Ugm3,
           MAX(CASE WHEN p.ParameterCode = 'o3'   THEN a.AvgValueUgm3 END) AS O3Ugm3
    FROM dbo.FactAirQualityDaily AS a JOIN dbo.DimPollutant AS p ON p.PollutantKey = a.PollutantKey
    GROUP BY a.DateKey, a.BoroughKey
)
SELECT d.[Date], b.Borough, t.Trips, t.RevenueUsd, aq.Pm25Ugm3, aq.No2Ugm3, aq.O3Ugm3,
       w.AvgTemperatureC, w.TotalPrecipitationMm
FROM taxi AS t
JOIN aq                          ON aq.DateKey = t.DateKey AND aq.BoroughKey = t.BoroughKey
JOIN dbo.DimDate AS d            ON d.DateKey = t.DateKey
JOIN dbo.DimBorough AS b         ON b.BoroughKey = t.BoroughKey
LEFT JOIN dbo.FactWeatherDaily AS w ON w.DateKey = t.DateKey;
GO

-- Monthly economics: USD vs EUR revenue, FX and GDP (Q3/Q4)
CREATE OR ALTER VIEW dbo.vw_economics_monthly AS
SELECT d.YearMonth, d.[Year],
       SUM(f.TripCount)                                     AS Trips,
       SUM(f.TotalRevenueUsd)                               AS RevenueUsd,
       SUM(f.TotalRevenueEur)                               AS RevenueEur,
       SUM(f.TotalRevenueUsd) / NULLIF(SUM(f.TripCount), 0) AS RevenuePerTripUsd,
       SUM(f.TotalRevenueEur) / NULLIF(SUM(f.TripCount), 0) AS RevenuePerTripEur,
       AVG(fx.UsdPerEur)                                    AS AvgUsdPerEur,
       MAX(g.GdpUsd)                                        AS UsaGdpUsd,
       MAX(g.GdpGrowthPct)                                  AS UsaGdpGrowthPct
FROM dbo.FactTaxiDaily AS f
JOIN dbo.DimDate AS d     ON d.DateKey = f.DateKey
LEFT JOIN dbo.DimFX AS fx ON fx.DateKey = f.DateKey
LEFT JOIN dbo.DimGDP AS g ON g.[Year] = d.[Year] AND g.CountryIso3 = 'USA'
GROUP BY d.YearMonth, d.[Year];
GO
