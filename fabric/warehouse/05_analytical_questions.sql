/* =====================================================================================
   Answers to the project's key analytical questions (run against wh_analytics)
   ===================================================================================== */

/* Q1 — How does traffic intensity (trips/day) relate to PM2.5 / NO2 in NYC?
        Pearson r computed in T-SQL per borough. */
WITH x AS (
    SELECT Borough, CAST(Trips AS float) AS t, CAST(Pm25Ugm3 AS float) AS p, CAST(No2Ugm3 AS float) AS n
    FROM dbo.vw_mobility_air_quality
)
SELECT Borough,
       COUNT(*) AS Days,
       (AVG(t * p) - AVG(t) * AVG(p)) / NULLIF(STDEVP(t) * STDEVP(p), 0) AS PearsonR_Trips_PM25,
       (AVG(t * n) - AVG(t) * AVG(n)) / NULLIF(STDEVP(t) * STDEVP(n), 0) AS PearsonR_Trips_NO2
FROM x
WHERE p IS NOT NULL OR n IS NOT NULL
GROUP BY Borough
ORDER BY Borough;

/* Q2 — Which zones/times show the strongest link between demand and pollution peaks?
        Top pickup zones by uplift in trips on high-PM2.5 days (top quartile) vs other days. */
WITH city_pm AS (
    SELECT a.DateKey, AVG(a.AvgValueUgm3) AS Pm25
    FROM dbo.FactAirQualityDaily AS a JOIN dbo.DimPollutant AS p ON p.PollutantKey = a.PollutantKey
    WHERE p.ParameterCode = 'pm25'
    GROUP BY a.DateKey
), ranked AS (
    SELECT DateKey, Pm25, NTILE(4) OVER (ORDER BY Pm25) AS Quartile FROM city_pm
)
SELECT TOP 20 z.Borough, z.Zone,
       AVG(CASE WHEN r.Quartile = 4 THEN CAST(f.TripCount AS float) END) AS AvgTripsHighPm25Days,
       AVG(CASE WHEN r.Quartile < 4 THEN CAST(f.TripCount AS float) END) AS AvgTripsOtherDays,
       AVG(CASE WHEN r.Quartile = 4 THEN CAST(f.TripCount AS float) END)
         / NULLIF(AVG(CASE WHEN r.Quartile < 4 THEN CAST(f.TripCount AS float) END), 0) - 1 AS Uplift
FROM dbo.FactTaxiDaily AS f
JOIN ranked AS r      ON r.DateKey = f.DateKey
JOIN dbo.DimZone AS z ON z.ZoneKey = f.ZoneKey
GROUP BY z.Borough, z.Zone
HAVING SUM(f.TripCount) > 10000
ORDER BY Uplift DESC;
-- Hour-of-day profile: see lh_gold.dbo.gold_hourly_profile_by_pollution

/* Q3 — Average revenue per trip in USD vs EUR and the FX effect */
SELECT YearMonth, Trips,
       CAST(RevenuePerTripUsd AS decimal(10, 2)) AS RevenuePerTripUsd,
       CAST(RevenuePerTripEur AS decimal(10, 2)) AS RevenuePerTripEur,
       CAST(AvgUsdPerEur AS decimal(10, 4))      AS AvgUsdPerEur,
       -- EUR revenue change explained by FX alone vs. the previous month
       CAST(100.0 * (LAG(AvgUsdPerEur) OVER (ORDER BY YearMonth) / AvgUsdPerEur - 1) AS decimal(8, 2)) AS FxEffectPct,
       CAST(100.0 * (RevenuePerTripUsd / LAG(RevenuePerTripUsd) OVER (ORDER BY YearMonth) - 1) AS decimal(8, 2)) AS UsdChangePct
FROM dbo.vw_economics_monthly
ORDER BY YearMonth;

/* Q4 — Multi-year: mobility & economic growth vs environmental quality */
SELECT d.[Year],
       SUM(f.TripCount)                             AS Trips,
       SUM(f.TotalRevenueUsd)                       AS RevenueUsd,
       MAX(g.GdpUsd)                                AS UsaGdpUsd,
       MAX(g.GdpGrowthPct)                          AS UsaGdpGrowthPct,
       (SELECT AVG(a.AvgValueUgm3) FROM dbo.FactAirQualityDaily a JOIN dbo.DimPollutant p ON p.PollutantKey = a.PollutantKey
         JOIN dbo.DimDate d2 ON d2.DateKey = a.DateKey WHERE p.ParameterCode = 'pm25' AND d2.[Year] = d.[Year]) AS AvgPm25,
       (SELECT AVG(a.AvgValueUgm3) FROM dbo.FactAirQualityDaily a JOIN dbo.DimPollutant p ON p.PollutantKey = a.PollutantKey
         JOIN dbo.DimDate d2 ON d2.DateKey = a.DateKey WHERE p.ParameterCode = 'no2' AND d2.[Year] = d.[Year]) AS AvgNo2
FROM dbo.FactTaxiDaily AS f
JOIN dbo.DimDate AS d     ON d.DateKey = f.DateKey
LEFT JOIN dbo.DimGDP AS g ON g.[Year] = d.[Year] AND g.CountryIso3 = 'USA'
GROUP BY d.[Year]
ORDER BY d.[Year];
