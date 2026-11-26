# Governance, security & monitoring

## 1. Workspace roles & access

| Role | Who | Can |
|---|---|---|
| Admin | project owner | everything, including sharing and capacity settings |
| Member | data engineers | create and edit items, run pipelines |
| Contributor | service principal `sp-fabric-integrations` | read OneLake for `weather_sync` and the DQ bot. **Read-only by convention**: it only uses GET/list on OneLake. Prefer OneLake data-access roles restricted to `lh_gold/Tables/gold_weather_enriched_hourly` and `lh_silver/Tables` |
| Viewer | analysts / report consumers | read reports and query the SQL endpoint. Borough-restricted through RLS |

Tenant setting required for the external jobs: *Developer settings → Service principals can use Fabric APIs*,
scoped to a security group that contains the service principal.

## 2. Row-Level Security

* **Warehouse** (`04_row_level_security.sql`): table `rls.UserBoroughAccess` maps each UPN to a borough
  (or `*`). Predicate `rls.fn_borough_predicate` is applied to `FactAirQualityDaily` and `DimZone`.
* **Power BI semantic model** (Direct Lake bypasses SQL RLS, so mirror it here):
  *Model → Manage roles*:
  * `CityPlanner`: no filter.
  * `BoroughAnalyst`: on `DimBorough`:
    ```DAX
    [Borough] IN
      SELECTCOLUMNS(
        FILTER(UserBoroughAccess, UserBoroughAccess[UserPrincipalName] = USERPRINCIPALNAME()),
        "b", UserBoroughAccess[Borough])
    || CONTAINS(UserBoroughAccess, UserBoroughAccess[UserPrincipalName], USERPRINCIPALNAME(),
                UserBoroughAccess[Borough], "*")
    ```
  Add `rls.UserBoroughAccess` to the model (no relationships). Assign Entra ID groups to the roles under
  *Security* on the semantic model. Test with **View as → Other user**.

## 3. Lineage & catalog (Purview)

* Fabric's **lineage view** shows item-level lineage automatically (see [lineage.md](lineage.md)).
* **Microsoft Purview hub** (Settings → Microsoft Purview hub) shows the workspace in the Purview Data Map.
  The Fabric tenant is scanned automatically, so lineage and sensitivity labels are visible there.
* **Endorsement:** mark `wh_analytics`, the semantic model and `lh_gold` as *Promoted*. Once validated,
  mark them *Certified*.
* **Sensitivity labels:** *General* for every item. All sources are public open data with no personal data.
  TLC trips are already anonymised by zone.

## 4. Refresh schedules

| Item | Schedule | Why |
|---|---|---|
| `pl_master_medallion` | daily 06:00 (Europe/Amsterdam) | ECB publishes around 16:00 CET and OpenAQ daily aggregates close at local midnight |
| `pl_ingest_nyc_taxi` | via master (loads `lagMonths..lagMonths+monthsToLoad`) | TLC publishes monthly with ~2-month lag. Idempotent overwrite |
| Semantic model | Direct Lake: automatic. Import: after the pipeline (*Refresh semantic model* activity) | |
| `weather_sync` (external) | hourly (`SYNC_INTERVAL_MINUTES`) | the Gold table changes daily. Hourly keeps the api mode fresh |
| DQ bot daily report | `/subscribe 07:00` (UTC) | after the 06:00 pipeline |

## 5. Monitoring & alerting

* **Monitoring hub:** every pipeline, dataflow and notebook run, with duration and status.
* **Pipeline failure → Telegram** (`Notify_Failure_Telegram` Web activity), or an *Office 365 Outlook*
  activity if you prefer email.
* **Data Activator** (optional): a reflex on `dq_runs` (`success = false`) → Teams message.
* **Audit tables:** `bronze_ingestion_log` (files), `LoadAudit` (warehouse rows per load), `sync_runs`
  (external job), `dq_runs` / `dq_expectation_results` (quality). All are charted in Grafana *Data Quality*
  and *Pipeline health*.

## 6. Data-quality policy

| Layer | Control |
|---|---|
| Bronze | immutable raw copies and append-only tables. Nothing is deleted, so any day can be reprocessed |
| Silver | hard business rules → `silver_taxi_trips_quarantine` with `dq_reason`. Rows are never silently dropped |
| Silver → Gold | Great Expectations suites (69 expectations): completeness, validity, uniqueness, distribution, freshness, volume. Each check has severity **error** (fails the dataset) or **warning** (reported only) |
| Gold | low-coverage air-quality days (< 75 %) excluded from facts; FX forward-fill flagged by `is_published_rate` |

## 7. Secrets

* OpenAQ API key: **Azure Key Vault** secret `openaq-api-key`, read with `notebookutils.credentials.getSecret`
  in notebooks. For Dataflows, use a parameter with restricted edit rights.
* Telegram token: pipeline `securestring` parameter. Mark the Web activity *Secure input*.
* External jobs: `.env`, never committed (`.gitignore`). In production use Docker secrets or a managed identity.

## 8. Retention

* OneLake: Delta `VACUUM` older than 7 days through *Lakehouse → Maintenance* (weekly), plus `OPTIMIZE`
  with V-Order on `silver_taxi_trips`.
* TimescaleDB: chunks older than 180 days are compressed (`add_compression_policy`). Add
  `add_retention_policy('weather_enriched', INTERVAL '3 years')` if storage matters.
