"""Generate the provisioned Grafana dashboards (JSON) from compact panel definitions.

    python grafana/build_dashboards.py      # writes grafana/dashboards/*.json

Editing a dashboard: change the SQL/layout here and re-run (or edit in the Grafana UI —
provisioning allows UI updates — and export the JSON back into grafana/dashboards/).
"""
from __future__ import annotations

import json
from pathlib import Path

DS = {"type": "grafana-postgresql-datasource", "uid": "timescaledb"}
OUT = Path(__file__).resolve().parent / "dashboards"
WX_FILTER = "location_name IN ($location) AND source IN ($source) AND $__timeFilter(ts_utc)"


class Layout:
    """Left-to-right, top-to-bottom grid placement (24 columns)."""

    def __init__(self):
        self.x, self.y, self.row_h, self.next_id = 0, 0, 0, 1

    def place(self, w: int, h: int) -> dict:
        if self.x + w > 24:
            self.x, self.y, self.row_h = 0, self.y + self.row_h, 0
        pos = {"x": self.x, "y": self.y, "w": w, "h": h}
        self.x += w
        self.row_h = max(self.row_h, h)
        return pos

    def newline(self):
        if self.x:
            self.x, self.y, self.row_h = 0, self.y + self.row_h, 0

    def pid(self) -> int:
        self.next_id += 1
        return self.next_id


def target(sql: str, fmt: str = "time_series", ref: str = "A") -> dict:
    return {"refId": ref, "datasource": DS, "editorMode": "code", "format": fmt, "rawQuery": True, "rawSql": sql.strip()}


def panel(lay: Layout, kind: str, title: str, sqls, w=12, h=8, fmt="time_series", unit=None,
          description="", options=None, defaults=None, overrides=None) -> dict:
    sqls = [sqls] if isinstance(sqls, str) else sqls
    fd = {"unit": unit} if unit else {}
    fd.update(defaults or {})
    return {
        "id": lay.pid(), "type": kind, "title": title, "description": description, "datasource": DS,
        "gridPos": lay.place(w, h),
        "targets": [target(s, fmt, chr(65 + i)) for i, s in enumerate(sqls)],
        "fieldConfig": {"defaults": fd, "overrides": overrides or []},
        "options": options or {},
    }


def row(lay: Layout, title: str) -> dict:
    lay.newline()
    p = {"id": lay.pid(), "type": "row", "title": title, "collapsed": False, "panels": [],
         "gridPos": {"x": 0, "y": lay.y, "w": 24, "h": 1}}
    lay.y += 1
    return p


def axis_right(name: str, unit: str | None = None) -> dict:
    props = [{"id": "custom.axisPlacement", "value": "right"}]
    if unit:
        props.append({"id": "unit", "value": unit})
    return {"matcher": {"id": "byName", "options": name}, "properties": props}


def thresholds(*steps) -> dict:
    return {"thresholds": {"mode": "absolute", "steps": [{"color": c, "value": v} for v, c in steps]}}


def variable(name: str, label: str, sql: str) -> dict:
    return {"name": name, "label": label, "type": "query", "datasource": DS, "query": sql, "definition": sql,
            "refresh": 2, "includeAll": True, "multi": True, "current": {"selected": True, "text": "All", "value": "$__all"},
            "sort": 1}


def dashboard(uid: str, title: str, panels: list, variables: list, time_from: str, description: str) -> dict:
    return {
        "uid": uid, "title": title, "description": description, "editable": True, "schemaVersion": 39,
        "tags": ["fabric-project", "timescaledb"], "timezone": "browser", "refresh": "5m",
        "time": {"from": time_from, "to": "now"}, "graphTooltip": 1,
        "templating": {"list": variables}, "panels": panels,
        "annotations": {"list": [{
            "name": "Severe weather", "datasource": DS, "enable": True, "iconColor": "red",
            "rawQuery": f"SELECT ts_utc AS time, weather_category || ' · gusts ' || round(wind_gusts_kmh) || ' km/h' AS text "
                        f"FROM weather_enriched WHERE is_severe AND {WX_FILTER}",
            "target": target(f"SELECT ts_utc AS time, weather_category || ' · gusts ' || round(wind_gusts_kmh) || ' km/h' AS text "
                             f"FROM weather_enriched WHERE is_severe AND {WX_FILTER}", "table"),
        }]} if uid == "weather-mobility" else {"list": []},
    }


# ======================================================================= weather × mobility
def weather_dashboard() -> dict:
    L = Layout()
    stat_opts = {"reduceOptions": {"calcs": ["lastNotNull"], "fields": "", "values": False},
                 "colorMode": "background", "graphMode": "area", "textMode": "auto"}
    P = [row(L, "Now")]
    P += [
        panel(L, "stat", "Temperature", f"SELECT ts_utc AS time, temperature_c AS \"°C\" FROM weather_enriched WHERE {WX_FILTER} ORDER BY 1",
              w=4, h=5, unit="celsius", options=stat_opts,
              defaults=thresholds((None, "blue"), (0, "green"), (20, "yellow"), (27, "red"))),
        panel(L, "stat", "Feels like", f"SELECT ts_utc AS time, apparent_temperature_c AS \"°C\" FROM weather_enriched WHERE {WX_FILTER} ORDER BY 1",
              w=4, h=5, unit="celsius", options=stat_opts,
              defaults=thresholds((None, "blue"), (0, "green"), (20, "yellow"), (27, "red"))),
        panel(L, "stat", "Precipitation, last 24 h", f"SELECT ts_utc AS time, precip_24h_mm AS mm FROM weather_enriched WHERE {WX_FILTER} ORDER BY 1",
              w=4, h=5, unit="lengthmm", options=stat_opts,
              defaults=thresholds((None, "green"), (2.5, "yellow"), (10, "orange"), (25, "red"))),
        panel(L, "stat", "PM2.5", f"SELECT ts_utc AS time, pm25_ugm3 AS \"µg/m³\" FROM weather_enriched WHERE {WX_FILTER} AND pm25_ugm3 IS NOT NULL ORDER BY 1",
              w=4, h=5, unit="conµgm3", options=stat_opts, description="EPA AQI breakpoints: 9 / 35.4 / 55.4 µg/m³",
              defaults=thresholds((None, "green"), (9.1, "yellow"), (35.5, "orange"), (55.5, "red"))),
        panel(L, "stat", "Severe-weather hours (range)", f"SELECT count(*) FILTER (WHERE is_severe) AS hours FROM weather_enriched WHERE {WX_FILTER}",
              w=4, h=5, fmt="table", options=stat_opts, defaults=thresholds((None, "green"), (1, "orange"), (6, "red"))),
        panel(L, "stat", "Last sync", """SELECT finished_at AS time, CASE WHEN status = 'success' THEN 1 ELSE 0 END AS ok,
              rows_upserted FROM sync_runs ORDER BY run_id DESC LIMIT 1""",
              w=4, h=5, fmt="table", options={**stat_opts, "reduceOptions": {"calcs": ["lastNotNull"], "fields": "/^ok$/", "values": False}},
              description="1 = last weather_sync run succeeded",
              defaults={"mappings": [{"type": "value", "options": {"1": {"text": "OK", "color": "green"},
                                                                     "0": {"text": "FAILED", "color": "red"}}}]}),
    ]
    P.append(row(L, "Weather"))
    P += [
        panel(L, "timeseries", "Temperature & feels-like",
              f"SELECT ts_utc AS time, temperature_c AS temperature, apparent_temperature_c AS feels_like, dew_point_c AS dew_point "
              f"FROM weather_enriched WHERE {WX_FILTER} ORDER BY 1", unit="celsius"),
        panel(L, "timeseries", "Precipitation (hourly bars) & 24 h rolling sum",
              f"SELECT ts_utc AS time, precipitation_mm AS hourly, precip_24h_mm AS rolling_24h, snowfall_cm AS snowfall_cm "
              f"FROM weather_enriched WHERE {WX_FILTER} ORDER BY 1", unit="lengthmm",
              overrides=[{"matcher": {"id": "byName", "options": "hourly"},
                          "properties": [{"id": "custom.drawStyle", "value": "bars"}, {"id": "custom.fillOpacity", "value": 60}]},
                         axis_right("rolling_24h")]),
        panel(L, "timeseries", "Wind speed & gusts",
              f"SELECT ts_utc AS time, wind_speed_kmh AS wind, wind_gusts_kmh AS gusts FROM weather_enriched WHERE {WX_FILTER} ORDER BY 1",
              unit="velocitykmh", defaults={"custom": {"thresholdsStyle": {"mode": "line"}}, **thresholds((None, "transparent"), (60, "red"))}),
        panel(L, "timeseries", "Air quality: PM2.5, NO₂, O₃",
              f"SELECT ts_utc AS time, pm25_ugm3 AS pm25, no2_ugm3 AS no2, o3_ugm3 AS o3 FROM weather_enriched WHERE {WX_FILTER} ORDER BY 1",
              unit="conµgm3", description="api source: hourly CAMS model; fabric source: OpenAQ daily station average"),
        panel(L, "piechart", "Hours by weather category",
              f"SELECT weather_category, count(*) AS hours FROM weather_enriched WHERE {WX_FILTER} GROUP BY 1 ORDER BY 2 DESC",
              w=8, fmt="table", options={"reduceOptions": {"values": True, "calcs": [], "fields": ""},
                                         "pieType": "donut", "legend": {"displayMode": "table", "placement": "right", "values": ["value", "percent"]}}),
        panel(L, "timeseries", "Daily temperature range (min / avg / max)",
              f"SELECT date_trunc('day', ts_utc) AS time, min(temperature_c) AS min, avg(temperature_c) AS avg, "
              f"max(temperature_c) AS max FROM weather_enriched WHERE {WX_FILTER} GROUP BY 1 ORDER BY 1",
              w=16, unit="celsius",
              overrides=[{"matcher": {"id": "byName", "options": "min"},
                          "properties": [{"id": "custom.fillBelowTo", "value": "max"}, {"id": "custom.lineWidth", "value": 0}]},
                         {"matcher": {"id": "byName", "options": "max"},
                          "properties": [{"id": "custom.lineWidth", "value": 0}]}]),
    ]
    P.append(row(L, "Weather × mobility (fabric source — taxi columns come from the Gold layer)"))
    P += [
        panel(L, "timeseries", "Taxi trips per hour vs temperature",
              f"SELECT ts_utc AS time, taxi_trips AS trips, temperature_c AS temperature FROM weather_enriched "
              f"WHERE {WX_FILTER} AND taxi_trips IS NOT NULL ORDER BY 1",
              overrides=[axis_right("temperature", "celsius")]),
        panel(L, "barchart", "Demand vs normal (trips ÷ same-hour-of-week baseline) by weather",
              f"SELECT weather_category, round(avg(trips_vs_baseline)::numeric, 3) AS demand_index, count(*) AS hours "
              f"FROM weather_enriched WHERE {WX_FILTER} AND trips_vs_baseline IS NOT NULL GROUP BY 1 ORDER BY 2 DESC",
              fmt="table", description="1.00 = typical demand for that weekday/hour; >1 more trips than usual",
              options={"xField": "weather_category", "orientation": "horizontal", "showValue": "always"},
              defaults=thresholds((None, "red"), (0.97, "yellow"), (1.03, "green"))),
        panel(L, "barchart", "Average trips per hour by temperature band",
              f"SELECT temp_band, round(avg(taxi_trips)) AS avg_trips, round(avg(avg_fare_usd)::numeric, 2) AS avg_fare_usd "
              f"FROM weather_enriched WHERE {WX_FILTER} AND taxi_trips IS NOT NULL GROUP BY 1 "
              f"ORDER BY array_position(ARRAY['freezing','cold','mild','warm','hot'], temp_band)",
              fmt="table", options={"xField": "temp_band", "showValue": "auto"}),
        panel(L, "barchart", "Rain effect: average trip minutes & speed by precipitation intensity",
              f"SELECT precip_intensity, round(avg(avg_trip_minutes)::numeric, 2) AS trip_minutes, "
              f"round(avg(avg_speed_mph)::numeric, 2) AS speed_mph FROM weather_enriched WHERE {WX_FILTER} "
              f"AND taxi_trips IS NOT NULL GROUP BY 1 ORDER BY array_position(ARRAY['none','light','moderate','heavy'], precip_intensity)",
              fmt="table", options={"xField": "precip_intensity", "showValue": "auto"}),
        panel(L, "timeseries", "Daily rollup (continuous aggregate weather_daily)",
              "SELECT day AS time, avg_temperature_c, precipitation_mm, taxi_trips FROM weather_daily "
              "WHERE location_name IN ($location) AND source IN ($source) AND $__timeFilter(day) ORDER BY 1",
              w=24, description="Requires TimescaleDB (continuous aggregate created by weather_sync)",
              overrides=[axis_right("taxi_trips"), {"matcher": {"id": "byName", "options": "precipitation_mm"},
                                                    "properties": [{"id": "custom.drawStyle", "value": "bars"}]}]),
    ]
    P.append(row(L, "Pipeline health"))
    P.append(panel(L, "table", "weather_sync runs",
                   "SELECT run_id, started_at, finished_at, source, window_start, window_end, rows_upserted, status, error "
                   "FROM sync_runs ORDER BY run_id DESC LIMIT 50", w=24, fmt="table",
                   overrides=[{"matcher": {"id": "byName", "options": "status"},
                               "properties": [{"id": "custom.cellOptions", "value": {"type": "color-background"}},
                                              {"id": "mappings", "value": [{"type": "value", "options": {
                                                  "success": {"color": "green"}, "failed": {"color": "red"}}}]}]}]))
    variables = [variable("location", "Location", "SELECT DISTINCT location_name FROM weather_enriched ORDER BY 1"),
                 variable("source", "Source", "SELECT DISTINCT source FROM weather_enriched ORDER BY 1")]
    return dashboard("weather-mobility", "NYC Weather × Mobility (TimescaleDB)", P, variables, "now-30d",
                     "Enriched hourly weather copied from Fabric Gold / Open-Meteo by the weather_sync job.")


# ============================================================================ data quality
def dq_dashboard() -> dict:
    L = Layout()
    P = [row(L, "Latest results")]
    P += [
        panel(L, "stat", "Overall success rate (latest run per dataset)",
              """SELECT round(100.0 * sum(successful) / nullif(sum(evaluated), 0), 1) AS pct FROM (
                   SELECT DISTINCT ON (dataset) successful, evaluated FROM dq_runs ORDER BY dataset, run_at DESC) t""",
              w=6, h=6, fmt="table", unit="percent",
              options={"reduceOptions": {"calcs": ["lastNotNull"], "values": False}, "colorMode": "background"},
              defaults=thresholds((None, "red"), (90, "orange"), (99.9, "green"))),
        panel(L, "bargauge", "Success % per dataset (latest run)",
              """SELECT DISTINCT ON (dataset) dataset, success_pct FROM dq_runs ORDER BY dataset, run_at DESC""",
              w=18, h=6, fmt="table", unit="percent",
              options={"orientation": "horizontal", "displayMode": "lcd", "reduceOptions": {"values": True, "calcs": [], "fields": ""}},
              defaults={"min": 0, "max": 100, **thresholds((None, "red"), (90, "orange"), (99.9, "green"))}),
    ]
    P.append(row(L, "History"))
    P += [
        panel(L, "timeseries", "Success % over time",
              "SELECT run_at AS time, dataset AS metric, success_pct FROM dq_runs WHERE $__timeFilter(run_at) ORDER BY 1",
              w=24, unit="percent", defaults={"min": 0, "max": 100, "custom": {"drawStyle": "line", "pointSize": 6, "showPoints": "always"}}),
        panel(L, "table", "Failed expectations (selected range)",
              """SELECT r.run_at, e.dataset, e.expectation_type, e.column_name, e.observed_value, e.details
                 FROM dq_expectation_results e JOIN dq_runs r USING (run_id, dataset)
                 WHERE NOT e.success AND $__timeFilter(r.run_at) ORDER BY r.run_at DESC LIMIT 200""",
              w=24, h=10, fmt="table"),
        panel(L, "table", "Runs",
              "SELECT run_at, run_id, dataset, trigger, source, rows_checked, evaluated, successful, unsuccessful, success_pct "
              "FROM dq_runs WHERE $__timeFilter(run_at) ORDER BY run_at DESC LIMIT 100", w=24, h=9, fmt="table"),
    ]
    return dashboard("data-quality", "Data Quality — Great Expectations", P, [], "now-7d",
                     "Results written by the data-quality bot / runner (integrations/data_quality).")


if __name__ == "__main__":
    OUT.mkdir(exist_ok=True)
    for d in (weather_dashboard(), dq_dashboard()):
        path = OUT / f"{d['uid']}.json"
        path.write_text(json.dumps(d, indent=2, ensure_ascii=False), encoding="utf-8")
        print(f"wrote dashboards/{path.name} ({len(d['panels'])} panels)")
