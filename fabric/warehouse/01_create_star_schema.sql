/* =====================================================================================
   wh_analytics — star schema DDL (Fabric Warehouse T-SQL)
   -------------------------------------------------------------------------------------
   Fabric Warehouse notes:
     * PK / FK constraints must be NONCLUSTERED … NOT ENFORCED (they inform the optimizer and
       Power BI relationship detection, uniqueness is guaranteed by the load procedure).
     * Supported types only: no nvarchar/datetime/tinyint/money → varchar, datetime2(6), smallint, decimal.
   Run once (idempotent: drops and recreates).
   ===================================================================================== */

-- ---------- clean re-create ---------------------------------------------------------
DROP TABLE IF EXISTS dbo.FactTaxiDaily;
DROP TABLE IF EXISTS dbo.FactAirQualityDaily;
DROP TABLE IF EXISTS dbo.FactWeatherDaily;
DROP TABLE IF EXISTS dbo.DimDate;
DROP TABLE IF EXISTS dbo.DimZone;
DROP TABLE IF EXISTS dbo.DimBorough;
DROP TABLE IF EXISTS dbo.DimFX;
DROP TABLE IF EXISTS dbo.DimGDP;
DROP TABLE IF EXISTS dbo.DimPollutant;
DROP TABLE IF EXISTS dbo.LoadAudit;
GO

-- ---------- dimensions --------------------------------------------------------------
CREATE TABLE dbo.DimDate (
    DateKey        int          NOT NULL,   -- yyyymmdd
    [Date]         date         NOT NULL,
    [Year]         smallint     NOT NULL,
    [Quarter]      smallint     NOT NULL,
    [Month]        smallint     NOT NULL,
    MonthName      varchar(12)  NOT NULL,
    YearMonth      char(7)      NOT NULL,
    [Day]          smallint     NOT NULL,
    DayOfWeek      smallint     NOT NULL,   -- 1 = Sunday … 7 = Saturday
    DayName        varchar(12)  NOT NULL,
    WeekOfYear     smallint     NOT NULL,
    IsWeekend      bit          NOT NULL,
    Season         varchar(10)  NOT NULL
);

CREATE TABLE dbo.DimBorough (
    BoroughKey     int          NOT NULL,
    Borough        varchar(32)  NOT NULL
);

CREATE TABLE dbo.DimZone (
    ZoneKey        int          NOT NULL,   -- TLC LocationID
    BoroughKey     int          NOT NULL,
    Borough        varchar(32)  NOT NULL,
    Zone           varchar(64)  NULL,
    ServiceZone    varchar(32)  NULL,
    IsAirport      bit          NOT NULL
);

CREATE TABLE dbo.DimFX (
    DateKey          int            NOT NULL,
    FxDate           date           NOT NULL,
    UsdPerEur        decimal(12, 6) NULL,    -- ECB quote: USD for 1 EUR
    EurPerUsd        decimal(12, 6) NULL,    -- used to convert taxi revenue to EUR
    UsdPerEur30dAvg  decimal(12, 6) NULL,
    IsPublishedRate  bit            NOT NULL -- 0 = weekend/holiday, forward-filled
);

CREATE TABLE dbo.DimGDP (
    GdpKey         int            NOT NULL,  -- surrogate: Year * 1000 + country ordinal
    CountryIso3    char(3)        NOT NULL,
    CountryName    varchar(64)    NOT NULL,
    [Year]         smallint       NOT NULL,
    GdpUsd         decimal(20, 2) NULL,
    GdpGrowthPct   decimal(9, 3)  NULL,
    IsReported     bit            NOT NULL
);

CREATE TABLE dbo.DimPollutant (
    PollutantKey          int           NOT NULL,
    ParameterCode         varchar(8)    NOT NULL,
    PollutantName         varchar(48)   NOT NULL,
    Unit                  varchar(8)    NOT NULL,
    WhoAnnualGuidelineUgm3 decimal(8, 2) NULL
);

-- ---------- facts -------------------------------------------------------------------
CREATE TABLE dbo.FactTaxiDaily (
    DateKey                 int            NOT NULL,
    ZoneKey                 int            NOT NULL,   -- pickup zone
    TripCount               int            NOT NULL,
    PassengerCount          bigint         NULL,
    TotalDistanceMi         decimal(14, 2) NULL,
    FareAmountUsd           decimal(14, 2) NULL,
    TipAmountUsd            decimal(14, 2) NULL,
    TotalRevenueUsd         decimal(14, 2) NULL,
    TotalRevenueEur         decimal(14, 2) NULL,
    AvgDurationMin          decimal(9, 2)  NULL,
    AvgDistanceMi           decimal(9, 3)  NULL,
    CardTripCount           int            NULL,
    AirportTripCount        int            NULL,
    AvgRevenuePerTripUsd    decimal(12, 4) NULL,
    AvgRevenuePerTripEur    decimal(12, 4) NULL
);

CREATE TABLE dbo.FactAirQualityDaily (
    DateKey          int            NOT NULL,
    BoroughKey       int            NOT NULL,
    PollutantKey     int            NOT NULL,
    AvgValueUgm3     decimal(12, 3) NULL,
    MaxValueUgm3     decimal(12, 3) NULL,
    MinValueUgm3     decimal(12, 3) NULL,
    StationCount     int            NOT NULL
);

CREATE TABLE dbo.FactWeatherDaily (
    DateKey                 int            NOT NULL,
    AvgTemperatureC         decimal(6, 2)  NULL,
    MinTemperatureC         decimal(6, 2)  NULL,
    MaxTemperatureC         decimal(6, 2)  NULL,
    TotalPrecipitationMm    decimal(8, 2)  NULL,
    TotalSnowfallCm         decimal(8, 2)  NULL,
    MaxWindGustKmh          decimal(6, 1)  NULL,
    AvgHumidityPct          decimal(5, 1)  NULL,
    PrecipitationHours      int            NULL,
    SevereHours             int            NULL,
    DominantWeatherCategory varchar(16)    NULL
);

CREATE TABLE dbo.LoadAudit (
    LoadId       varchar(36)  NOT NULL,
    TableName    varchar(64)  NOT NULL,
    RowsLoaded   bigint       NOT NULL,
    LoadedAtUtc  datetime2(6) NOT NULL
);
GO

-- ---------- keys (informational, NOT ENFORCED) --------------------------------------
ALTER TABLE dbo.DimDate      ADD CONSTRAINT PK_DimDate      PRIMARY KEY NONCLUSTERED (DateKey)      NOT ENFORCED;
ALTER TABLE dbo.DimBorough   ADD CONSTRAINT PK_DimBorough   PRIMARY KEY NONCLUSTERED (BoroughKey)   NOT ENFORCED;
ALTER TABLE dbo.DimZone      ADD CONSTRAINT PK_DimZone      PRIMARY KEY NONCLUSTERED (ZoneKey)      NOT ENFORCED;
ALTER TABLE dbo.DimFX        ADD CONSTRAINT PK_DimFX        PRIMARY KEY NONCLUSTERED (DateKey)      NOT ENFORCED;
ALTER TABLE dbo.DimGDP       ADD CONSTRAINT PK_DimGDP       PRIMARY KEY NONCLUSTERED (GdpKey)       NOT ENFORCED;
ALTER TABLE dbo.DimPollutant ADD CONSTRAINT PK_DimPollutant PRIMARY KEY NONCLUSTERED (PollutantKey) NOT ENFORCED;

ALTER TABLE dbo.DimZone ADD CONSTRAINT FK_DimZone_Borough FOREIGN KEY (BoroughKey) REFERENCES dbo.DimBorough (BoroughKey) NOT ENFORCED;
ALTER TABLE dbo.FactTaxiDaily ADD CONSTRAINT FK_FactTaxi_Date FOREIGN KEY (DateKey) REFERENCES dbo.DimDate (DateKey) NOT ENFORCED;
ALTER TABLE dbo.FactTaxiDaily ADD CONSTRAINT FK_FactTaxi_Zone FOREIGN KEY (ZoneKey) REFERENCES dbo.DimZone (ZoneKey) NOT ENFORCED;
ALTER TABLE dbo.FactTaxiDaily ADD CONSTRAINT FK_FactTaxi_FX   FOREIGN KEY (DateKey) REFERENCES dbo.DimFX (DateKey)   NOT ENFORCED;
ALTER TABLE dbo.FactAirQualityDaily ADD CONSTRAINT FK_FactAQ_Date      FOREIGN KEY (DateKey)      REFERENCES dbo.DimDate (DateKey)           NOT ENFORCED;
ALTER TABLE dbo.FactAirQualityDaily ADD CONSTRAINT FK_FactAQ_Borough   FOREIGN KEY (BoroughKey)   REFERENCES dbo.DimBorough (BoroughKey)     NOT ENFORCED;
ALTER TABLE dbo.FactAirQualityDaily ADD CONSTRAINT FK_FactAQ_Pollutant FOREIGN KEY (PollutantKey) REFERENCES dbo.DimPollutant (PollutantKey) NOT ENFORCED;
ALTER TABLE dbo.FactWeatherDaily ADD CONSTRAINT FK_FactWeather_Date FOREIGN KEY (DateKey) REFERENCES dbo.DimDate (DateKey) NOT ENFORCED;
GO

-- ---------- static reference rows ---------------------------------------------------
INSERT INTO dbo.DimPollutant (PollutantKey, ParameterCode, PollutantName, Unit, WhoAnnualGuidelineUgm3) VALUES
    (1, 'pm25', 'Fine particulate matter (PM2.5)', 'µg/m³', 5.00),
    (2, 'pm10', 'Particulate matter (PM10)',       'µg/m³', 15.00),
    (3, 'no2',  'Nitrogen dioxide',                'µg/m³', 10.00),
    (4, 'o3',   'Ozone',                           'µg/m³', 60.00),   -- WHO peak-season guideline
    (5, 'so2',  'Sulphur dioxide',                 'µg/m³', NULL),
    (6, 'co',   'Carbon monoxide',                 'µg/m³', NULL);
