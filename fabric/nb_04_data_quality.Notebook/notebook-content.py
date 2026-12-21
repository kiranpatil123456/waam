# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "jupyter",
# META     "jupyter_kernel_name": "python3.11"
# META   },
# META   "dependencies": {}
# META }

# MARKDOWN ********************

# # nb_04 – Data quality
# Runs the rule set against Silver, writes **dq_result** (one row per rule per run of this notebook), **dq_quarantine** (row-level register of rows
# that violate a *quarantine* rule – they stay in the facts but are flagged, because dropping a state row would corrupt the durations of the rows around it),
# plus the reference tables **ref_dq_rule** and **ref_open_issue** (questions to confirm with the customer).
# If the provided `cleaned.csv` is in `Files/landing`, rule **R14** reconciles the pipeline output against it row by row and value by value.

# CELL ********************

%pip install -U deltalake polars

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "jupyter_python"
# META }

# PARAMETERS CELL ********************

LAKEHOUSE_NAME = "lh_waam"
PRINT_ID = "2026-07-14_print01"
FAIL_ON_ERROR = True      # raise at the end if a severity='fail' rule fails (stops the orchestrator)
CLEANED_FILE = "cleaned.csv"

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "jupyter_python"
# META }

# CELL ********************

# ---- WAAM shared prelude (auto-injected into every notebook by tools/build_fabric_items.py) ----
# Same code runs in Microsoft Fabric (OneLake via abfss + delta-rs) and locally (folder + delta-rs),
# which is what lets the CI test the real notebook code.
import os, io, json, glob, shutil, tempfile, urllib.request
from datetime import datetime, timezone
import numpy as np
import polars as pl
from deltalake import DeltaTable, write_deltalake

import deltalake as _dl
if tuple(int(x) for x in _dl.__version__.split(".")[:2]) < (0, 20):
    raise RuntimeError(f"deltalake {_dl.__version__} is too old (need >= 0.20 for MERGE/predicate overwrite). "
                       "Run `%pip install -U deltalake polars` in the first cell or in a Fabric Environment.")
try:
    import notebookutils  # only exists inside Fabric
    IS_FABRIC = True
except ImportError:
    notebookutils = None
    IS_FABRIC = False

LOCAL_ROOT = os.environ.get("WAAM_LOCAL_ROOT", os.path.join(tempfile.gettempdir(), "waam_local_lakehouse"))
_TMP = tempfile.mkdtemp(prefix="waam_")

if IS_FABRIC:
    _ctx = notebookutils.runtime.context
    WORKSPACE_ID = _ctx.get("currentWorkspaceId")
    _lh = notebookutils.lakehouse.get(LAKEHOUSE_NAME, WORKSPACE_ID)
    LAKEHOUSE_ID = _lh["id"] if isinstance(_lh, dict) else _lh.id
    _BASE = f"abfss://{WORKSPACE_ID}@onelake.dfs.fabric.microsoft.com/{LAKEHOUSE_ID}"
    def _storage_options():
        # fresh token on every call (tokens expire after ~1 h)
        return {"bearer_token": notebookutils.credentials.getToken("storage"), "use_fabric_endpoint": "true"}
else:
    _BASE = LOCAL_ROOT
    os.makedirs(os.path.join(LOCAL_ROOT, "Tables"), exist_ok=True)
    os.makedirs(os.path.join(LOCAL_ROOT, "Files"), exist_ok=True)
    def _storage_options():
        return None

def table_uri(name):  return f"{_BASE}/Tables/{name}"
def files_uri(rel):   return f"{_BASE}/Files/{rel}"

def table_exists(name):
    try:
        DeltaTable(table_uri(name), storage_options=_storage_options()); return True
    except Exception:
        return False

def read_table(name):
    """Read a Delta table into a Polars DataFrame."""
    return pl.read_delta(table_uri(name), storage_options=_storage_options())

def write_table(name, df, predicate=None):
    """Idempotent write. predicate=None -> overwrite the table; otherwise replace only the rows matching the
    SQL predicate (e.g. "print_id = 'P1'"), so re-running one print never touches other prints."""
    tbl = df.to_arrow()
    kw = dict(storage_options=_storage_options())
    if predicate and table_exists(name):
        write_deltalake(table_uri(name), tbl, mode="overwrite", predicate=predicate, **kw)
    else:
        write_deltalake(table_uri(name), tbl, mode="overwrite", schema_mode="overwrite", **kw)
    print(f"  wrote {name}: {df.height:,} rows")

def upsert_table(name, df, keys):
    """MERGE (upsert) on business keys - used for Bronze so re-ingesting the same export adds nothing."""
    if not table_exists(name):
        write_table(name, df); return
    dt = DeltaTable(table_uri(name), storage_options=_storage_options())
    cond = " AND ".join(f"t.{k} = s.{k}" for k in keys)
    (dt.merge(df.to_arrow(), predicate=cond, source_alias="s", target_alias="t")
       .when_not_matched_insert_all().execute())
    print(f"  merged {name}: {df.height:,} source rows")

def maintain_table(name, retention_hours=168):
    """File compaction + vacuum (keeps small-file count and storage cost low)."""
    dt = DeltaTable(table_uri(name), storage_options=_storage_options())
    dt.optimize.compact()
    dt.vacuum(retention_hours=retention_hours, enforce_retention_duration=True, dry_run=False)

# ---------- landing files (CSV drops) ----------
def landing_exists(fname):
    if IS_FABRIC:
        return notebookutils.fs.exists(files_uri(f"landing/{fname}"))
    return os.path.exists(os.path.join(LOCAL_ROOT, "Files", "landing", fname))

def landing_to_local(fname):
    """Return a local path of a landing file (copies out of OneLake when running in Fabric)."""
    if not IS_FABRIC:
        return os.path.join(LOCAL_ROOT, "Files", "landing", fname)
    dst = os.path.join(_TMP, fname)
    notebookutils.fs.cp(files_uri(f"landing/{fname}"), "file:" + dst)
    return dst

def local_to_landing(local_path, fname):
    if IS_FABRIC:
        notebookutils.fs.mkdirs(files_uri("landing"))
        notebookutils.fs.cp("file:" + local_path, files_uri(f"landing/{fname}"))
    else:
        d = os.path.join(LOCAL_ROOT, "Files", "landing"); os.makedirs(d, exist_ok=True)
        shutil.copyfile(local_path, os.path.join(d, fname))

def utcnow(): return datetime.now(timezone.utc)
# ---- end prelude ----

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "jupyter_python"
# META }

# CELL ********************

w = read_table("silver_signal_wide").filter(pl.col("print_id") == PRINT_ID).sort("time_utc")
runs = read_table("silver_print_run").filter(pl.col("print_id") == PRINT_ID)
long = read_table("silver_signal_long").filter(pl.col("print_id") == PRINT_ID)
CORE = ["layer","task_state","arc_state_code","arc_voltage_V","current_A","tcp_x_mm","tcp_y_mm","tcp_z_mm","tcp_speed","z_correction_mm",
        "current_peak_set_A","current_base_set_A","pulse_freq_set_Hz","avc_voltage_set_V","wire_feed_set_rpm"]
now = utcnow().replace(tzinfo=timezone.utc)
results, quarantine = [], []

def rule(rid, name, severity, action, checked, failed, detail=""):
    status = "PASS" if failed == 0 else ("FAIL" if severity == "fail" else "WARN" if severity == "warn" else "INFO")
    results.append(dict(print_id=PRINT_ID, rule_id=rid, rule_name=name, severity=severity, action=action,
                        checked_rows=int(checked), failed_rows=int(failed), status=status, detail=detail, run_ts=now))

n = w.height
# R01 time strictly increasing
rule("R01", "time_utc strictly increasing", "fail", "fail", n, int((w["time_utc"].diff().dt.total_microseconds() <= 0).sum()))
# R02 no nulls in core signals
rule("R02", "no nulls in 15 core signals", "fail", "fail", n, int(w.select(pl.any_horizontal(pl.col(CORE).is_null())).sum().item()))
# R03 task_state in {1,2,3}
rule("R03", "task_state in {1 stopped, 2 paused, 3 running}", "fail", "fail", n, int((~w["task_state"].is_in([1, 2, 3])).sum()))
# R04 arc_state_code documented  -> quarantine register
und = w.filter(pl.col("arc_phase") == "undocumented")
rule("R04", "arc_state_code is a documented/known code", "warn", "flag + dq_quarantine", n, und.height,
     f"unknown codes: {sorted(und['arc_state_code'].unique().to_list())}")
for r in und.select("time_utc", "print_run", "layer", "task_state", "arc_state_code").iter_rows(named=True):
    quarantine.append(dict(print_id=PRINT_ID, rule_id="R04", **r, reason="undocumented arc_state_code", run_ts=now))
# R05 welding => current > 0
wd = w.filter(pl.col("is_welding"))
rule("R05", "welding implies current_A > 0", "warn", "flag", wd.height, int((wd["current_A"] <= 0).sum()))
# R06 voltage / current plausible ranges
rule("R06", "arc_voltage_V within 0..60 V", "warn", "flag", n, int(((w["arc_voltage_V"] < 0) | (w["arc_voltage_V"] > 60)).sum()))
rule("R07", "current_A within 0..500 A", "warn", "flag", n, int(((w["current_A"] < 0) | (w["current_A"] > 500)).sum()))
# R08 layer non-decreasing within a run
rr = w.filter(pl.col("print_run").is_not_null()).with_columns(pl.col("layer").diff().over("print_run").alias("dl"))
rule("R08", "layer non-decreasing within a print_run", "warn", "flag", rr.height, int((rr["dl"] < 0).sum()))
# R09 wire feed 0 while welding (dictionary: logged as 0 in layers 1-3, under review) - flagged, never imputed
rule("R09", "wire_feed_set_rpm = 0 while welding (known: layers 1-3, under review)", "warn", "flag, no imputation", wd.height,
     int((wd["wire_feed_set_rpm"] == 0).sum()), f"layers affected: {sorted(wd.filter(pl.col('wire_feed_set_rpm') == 0)['layer'].unique().to_list())}")
# R10 run windows must not overlap
rule("R10", "print_run windows do not overlap", "fail", "fail", runs.height, int(runs["overlaps_previous"].sum()))
# R11 signed int16 fixes applied (info)
fixed = long.filter(pl.col("was_int16_fixed"))
rule("R11", "signed-int16 values corrected (65336 -> -200)", "info", "corrected in Silver", long.filter(pl.col("field").is_in(["M1_extru_speed_r", "M2_extru_speed_r"])).height, fixed.height)
# R12 setpoint resends
ui = read_table("silver_setpoint_event").filter(pl.col("print_id") == PRINT_ID)
rule("R12", "dashboard events that repeat an unchanged value (Start re-send)", "info", "excluded from fact_setpoint_change", ui.height,
     int((~ui["is_change"]).sum()))
# R13 signals never part of KPIs
rule("R13", "signals with unconfirmed meaning are excluded from KPIs", "info", "see ref_open_issue", 3, 3, "AVC_Lorch_r, Extraccion, Habilitar_Robot")

# R14 reconciliation vs the customer's cleaned.csv
if landing_exists(CLEANED_FILE):
    c = pl.read_csv(landing_to_local(CLEANED_FILE), try_parse_dates=False, null_values=[""]) \
          .with_columns(pl.col("time_utc").str.to_datetime(time_zone="UTC", time_unit="us"))
    j = w.join(c, on="time_utc", how="full", suffix="_c", coalesce=True)
    only_one_side = int((j["arc_state_code"].is_null() | j["arc_state_code_c"].is_null()).sum())
    both = j.filter(pl.col("arc_state_code").is_not_null() & pl.col("arc_state_code_c").is_not_null())
    bad = 0; per_col = {}
    for col in CORE + ["print_run", "arc_phase", "is_welding", "t_window_s"]:
        a, b = both[col], both[col + "_c"]
        if a.dtype in (pl.Float32, pl.Float64) or b.dtype in (pl.Float32, pl.Float64):
            # cleaned.csv stores float32-precision values: compare with 1e-6 relative + 1e-5 absolute tolerance
            bf = b.cast(pl.Float64)
            m = ~((a.cast(pl.Float64) - bf).abs() <= 1e-5 + 1e-6 * bf.abs()) & ~(a.is_null() & b.is_null())
        else:
            m = ~((a.cast(pl.String) == b.cast(pl.String)) | (a.is_null() & b.is_null()))
        k = int(m.sum()); per_col[col] = k; bad += k
    rule("R14", "reconciliation with cleaned.csv (rows + all 19 comparable columns)", "fail", "fail", c.height, only_one_side + bad,
         f"rows only on one side: {only_one_side}; mismatching cells: {per_col}")
else:
    rule("R14", "reconciliation with cleaned.csv", "info", "skipped", 0, 0, "cleaned.csv not in Files/landing")

res = pl.DataFrame(results).with_columns(pl.col("run_ts").cast(pl.Datetime("us", "UTC")))
write_table("dq_result", res, predicate=f"print_id = '{PRINT_ID}'")
qschema = {"print_id": pl.String, "rule_id": pl.String, "time_utc": pl.Datetime("us", "UTC"), "print_run": pl.Int64, "layer": pl.Int64,
           "task_state": pl.Int64, "arc_state_code": pl.Int64, "reason": pl.String, "run_ts": pl.Datetime("us", "UTC")}
write_table("dq_quarantine", pl.DataFrame(quarantine, schema=qschema) if quarantine else pl.DataFrame(schema=qschema), predicate=f"print_id = '{PRINT_ID}'")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "jupyter_python"
# META }

# CELL ********************

# ---- reference tables (seeded from code so the model is self-documenting) ---------------------------------------
rules = res.select("rule_id", "rule_name", "severity", "action").unique("rule_id").sort("rule_id")
write_table("ref_dq_rule", rules)
issues = pl.DataFrame([
    ("OI-01", "AVC_Lorch_r", "Arc-length correction signal from the power source - meaning not confirmed (dictionary).", "excluded from KPIs", "open"),
    ("OI-02", "Extraccion / Habilitar_Robot", "Fume extraction / robot enabled flags - 'to be confirmed' (dictionary).", "excluded from KPIs", "open"),
    ("OI-03", "wire_feed_set_rpm", "Logged as 0 in layers 1-3 (under review by customer). Flagged by R09, never imputed.", "flag only", "open"),
    ("OI-04", "arc_state_code", "Codes outside 0/8559/9071 are labelled in cleaned.csv but not in the dictionary; 'undocumented' ones are 8 further codes.", "flag + dq_quarantine", "open"),
    ("OI-05", "current_A", "5 Hz sample of a 25 Hz pulse: not mean/RMS/peak. Power and heat-input KPIs are approximate.", "documented on every KPI", "accepted"),
    ("OI-06", "print_run", "PostgreSQL print_run table not provided; windows derived from Task_State==3. Switch automatically when bronze_pg_print_run exists.", "derived", "open"),
    ("OI-07", "PostgreSQL plan/setup values", "Marked illustrative by the customer.", "do not use for KPIs", "accepted"),
    ("OI-08", "time zone", "Data in UTC; local = UTC+2 h in July (Europe/Madrid). Check DST handling for other dates.", "LOCAL_TZ parameter", "open"),
], schema=["issue_id", "subject", "description", "handling", "status"], orient="row")
write_table("ref_open_issue", issues)

failed = res.filter(pl.col("status") == "FAIL")
for r_ in res.select("rule_id", "status", "failed_rows", "detail").iter_rows(named=True):
    print(f"{r_['rule_id']:4} {r_['status']:5} failed={r_['failed_rows']:<6} {r_['detail'][:110]}")
if FAIL_ON_ERROR and failed.height:
    raise RuntimeError("Data-quality failures: " + ", ".join(failed["rule_id"].to_list()))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "jupyter_python"
# META }
