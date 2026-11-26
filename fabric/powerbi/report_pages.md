# Power BI report: page layout

Semantic model: `wh_analytics` (Direct Lake), with the tables and views from `fabric/warehouse/`, the measures
from `measures.dax`, and the relationships listed in [docs/lineage.md](../../docs/lineage.md#star-schema).
Slicers synced across pages: **Date range** (`DimDate[Date]`) and **Borough** (`DimBorough[Borough]`).

## 1 · Mobility
| Visual | Fields |
|---|---|
| KPI cards | `Trips`, `Trips per Day`, `Avg Fare USD`, `Avg Trip Duration (min)`, `Trips YoY %` |
| Line chart | `DimDate[Date]` × `Trips`, `Trips 7d Avg` |
| Matrix heatmap | rows `DimDate[DayName]`, columns hour (from `nb_40` or a `vw` with hour), conditional formatting |
| Bar chart (top 15) | `DimZone[Zone]` × `Trips`, colour by `DimZone[Borough]` |
| Donut | `DimZone[ServiceZone]` × `Trips` (airports vs Yellow Zone vs Boro Zone) |

## 2 · Air quality
| Visual | Fields |
|---|---|
| KPI cards | `PM2.5 µg/m³`, `NO2 µg/m³`, `High PM2.5 Days`, `PM2.5 vs WHO guideline` |
| Line chart | `DimDate[Date]` × `PM2.5 µg/m³`, legend `DimBorough[Borough]`, constant line 9 µg/m³ |
| Line chart | `DimDate[Date]` × `NO2 µg/m³` by borough |
| Column chart | `DimDate[MonthName]` × `PM2.5 µg/m³` (seasonality) |

## 3 · Mobility vs air quality
| Visual | Fields |
|---|---|
| Combo chart | `DimDate[Date]`: columns `Trips`, line `PM2.5 µg/m³` (secondary axis) |
| Scatter | details `DimDate[DateKey]`, x `Trips`, y `PM2.5 µg/m³`, legend `DimDate[IsWeekend]`, trend line |
| Card | `Corr Trips vs PM2.5` (by borough in a small-multiples table) |
| Table | `lh_gold.gold_correlation_summary` (via SQL endpoint), borough × pollutant × lag |

## 4 · Economic impact
| Visual | Fields |
|---|---|
| Clustered columns | `DimDate[YearMonth]` × `Revenue USD`, `Revenue EUR` |
| Line (dual axis) | `Revenue per Trip USD`, `Revenue per Trip EUR`, secondary `USD per EUR` |
| Card | `FX Effect on EUR Revenue %` |
| Line | `DimDate[Year]` × `USA GDP (USD bn)` and `Revenue USD` (indexed) |

## RLS
Roles `CityPlanner` and `BoroughAnalyst`: see [docs/governance.md](../../docs/governance.md#2-row-level-security).
