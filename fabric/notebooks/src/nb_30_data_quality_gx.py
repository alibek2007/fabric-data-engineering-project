# %% [markdown]
# # nb_30_data_quality_gx — Great Expectations on the Silver layer (inside Fabric)
#
# Runs the **same declarative suites** as the Telegram bot (`integrations/data_quality/dq/suites.py`)
# directly on the Spark DataFrames of `lh_silver`, then:
#
# 1. appends one row per expectation to `lh_gold.dq_expectation_results` and a summary per dataset to
#    `lh_gold.dq_runs` (Power BI / SQL endpoint can report on data quality over time);
# 2. writes a standalone HTML report to `lh_gold/Files/dq_reports/`;
# 3. optionally pushes the summary + report to Telegram (pipeline parameters `telegram_*`).
#
# **Setup (once):**
# * Workspace → *New → Environment* `env_dq` → Public libraries → add `great_expectations==1.25.0` → Publish,
#   then select `env_dq` as this notebook's environment (recommended for scheduled runs), **or** keep the
#   `%pip` cell below (pipeline runs then need the notebook parameter `_inlineInstallationEnabled = True`).
# * Upload the folder `integrations/data_quality/dq` to `lh_gold/Files/code/dq` (Lakehouse explorer → Upload folder).

# %% [parameters]
telegram_bot_token = ""
telegram_chat_id = ""
datasets = "taxi_trips,air_quality,fx_rates,gdp,weather"
taxi_latest_months = 1          # validate only the newest N monthly partitions of silver_taxi_trips
fail_pipeline_on_error = False  # raise → pipeline activity fails when an error-level check fails

# %%
%pip install -q great_expectations==1.25.0

# %%
%run nb_00_config

# %%
import sys
import logging

if not notebookutils.fs.exists(files_path(LH_GOLD, "code/dq")):
    raise FileNotFoundError("Upload integrations/data_quality/dq to lh_gold/Files/code/dq first")
# mount lh_gold Files locally so the package can be imported regardless of the default lakehouse
mount = "/mnt/lh_gold_code"
notebookutils.fs.mount(files_path(LH_GOLD, "code"), mount)
sys.path.insert(0, notebookutils.fs.getMountPath(mount))

from dq import runner, report, notify          # noqa: E402
from dq.suites import all_specs                # noqa: E402

logging.getLogger("great_expectations").setLevel(logging.WARNING)

# %%
specs = all_specs(engine="spark")
wanted = [d.strip() for d in datasets.split(",") if d.strip()]
frames = {}
for name in wanted:
    lakehouse, table = specs[name].fabric_table
    if not table_exists(lakehouse, table):
        frames[name] = FileNotFoundError(f"{lakehouse}.{table} does not exist yet")
        continue
    df = read_table(lakehouse, table)
    if name == "taxi_trips":
        months = sorted(r[0] for r in df.select("source_month").distinct().collect())[-int(taxi_latest_months):]
        df = df.filter(F.col("source_month").isin(months))
        log(f"taxi_trips: validating partitions {months}")
    frames[name] = df

run = runner.run(frames, trigger="fabric_pipeline", source="fabric", specs=specs)
for d in run.datasets:
    log(f"{d.dataset:12} success={d.success} {d.successful}/{d.evaluated} rows={d.rows_checked} {d.error or ''}")

# %%
run_rows = [(run.run_id, d.dataset, run.run_at, run.trigger, run.source, int(d.rows_checked), d.evaluated, d.successful,
             d.evaluated - d.successful, float(d.success_pct), d.success, d.skipped, d.error) for d in run.datasets]
runs_df = spark.createDataFrame(run_rows, "run_id string, dataset string, run_at timestamp, trigger string, source string, "
                                          "rows_checked long, evaluated int, successful int, unsuccessful int, "
                                          "success_pct double, success boolean, skipped boolean, error string")
exp_rows = [(run.run_id, d.dataset, c.expectation, c.column, c.category, c.severity, c.description, c.success,
             c.observed, c.details) for d in run.datasets for c in d.checks]
exp_df = spark.createDataFrame(exp_rows, "run_id string, dataset string, expectation_type string, column_name string, "
                                         "category string, severity string, description string, success boolean, "
                                         "observed_value string, details string")
write_table(runs_df, LH_GOLD, "dq_runs", mode="append")
if exp_rows:
    write_table(exp_df, LH_GOLD, "dq_expectation_results", mode="append")

html = report.html_report(run)
report_name = f"dq_report_{run.run_at:%Y%m%d_%H%M%S}_{run.run_id}.html"
notebookutils.fs.put(files_path(LH_GOLD, f"dq_reports/{report_name}"), html, True)
displayHTML(html)

# %%
if telegram_bot_token and telegram_chat_id:
    notify.send_report(telegram_bot_token, telegram_chat_id, report.telegram_summary(run), html, report_name)
    log("report sent to Telegram")

notebookutils.fs.unmount(mount)
if fail_pipeline_on_error and not run.success:
    raise RuntimeError("Data-quality errors found: " +
                       ", ".join(d.dataset for d in run.datasets if not d.success))
