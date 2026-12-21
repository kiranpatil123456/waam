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

# # nb_03 – Gold star schema + KPIs
# | Table | Grain |
# |---|---|
# | `fact_process_sample` | one row per logged change (adds `dur_s` = how long the value held, `power_W`, local time) |
# | `fact_layer` | print_run × layer – arc-on time/ratio, arc starts/failures, voltage stability, energy, heat input, Z progression, dwell, anomaly flag |
# | `fact_arc_event` | one row per continuous welding episode |
# | `fact_setpoint_change` | one row per real operator setpoint change + process response 30 s before/after |
# | `dim_run`, `dim_layer`, `dim_signal`, `dim_arc_state`, `dim_date` | dimensions |
# **KPI caveat (applies to every current/power/heat-input KPI):** `current_A` is sampled at ~5 Hz from a 25 Hz pulsed waveform. It is *not* a true mean, RMS or peak.
# Power and heat input are therefore **approximate indicators** for comparing layers, not calibrated process values.
# All averages are **time-weighted** (weight = `dur_s`) because the data is logged on change.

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
LOCAL_TZ = "Europe/Madrid"        # README: local = UTC + 2 h (summer time in Barcelona, CIM-UPC)
MIN_WELD_S_FOR_ANOMALY = 10.0     # tiny re-start fragments are not scored
ANOMALY_Z = 3.5                   # robust z-score threshold (modified z, MAD based)
RESPONSE_WINDOW_S = 30.0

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
runs = read_table("silver_print_run").filter(pl.col("print_id") == PRINT_ID).sort("start_utc")
setp = read_table("silver_setpoint_event").filter(pl.col("print_id") == PRINT_ID)
sigdict = read_table("bronze_ref_signal_dictionary")
assert w.height > 0, "silver_signal_wide is empty - run nb_02"
pred = f"print_id = '{PRINT_ID}'"
def run_key():   # globally unique run key (print_run restarts at 1 for every print)
    return (pl.when(pl.col("print_run").is_not_null())
              .then(pl.lit(PRINT_ID) + pl.lit("|R") + pl.col("print_run").cast(pl.String).str.zfill(2)).otherwise(None).alias("run_key"))

# ---- fact_process_sample ------------------------------------------------------------------------------------
w = w.with_columns(
    ((pl.col("time_utc").shift(-1) - pl.col("time_utc")).dt.total_microseconds() / 1e6).fill_null(0.0).alias("dur_s"))
fps = w.with_columns(
    (pl.col("arc_voltage_V") * pl.col("current_A")).alias("power_W"),
    pl.col("time_utc").dt.convert_time_zone(LOCAL_TZ).dt.replace_time_zone(None).alias("time_local"),
    pl.col("time_utc").dt.date().alias("date_utc"),
    (pl.col("arc_phase") == "undocumented").alias("is_undocumented_arc_state"),
    run_key())
write_table("fact_process_sample", fps, predicate=pred)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "jupyter_python"
# META }

# CELL ********************

# ---- fact_layer ----------------------------------------------------------------------------------------------
# arc-start / arc-start-failure flags (row level, computed in time order across the whole print)
w = w.with_columns(
    pl.col("is_welding").shift(1, fill_value=False).alias("prev_welding"),
    pl.col("arc_phase").shift(-1).alias("next_phase"))
w = w.with_columns(
    (pl.col("is_welding") & ~pl.col("prev_welding")).alias("arc_start"),
    # arc ignition attempt that ends without welding: last 'arc_starting' row whose next phase is not welding
    ((pl.col("arc_phase") == "arc_starting") & (pl.col("next_phase") != "arc_starting") & (pl.col("next_phase") != "welding")
     ).fill_null(False).alias("arc_start_failure"))

r = w.filter(pl.col("print_run").is_not_null())
wm = pl.col("is_welding")
agg = (r.group_by(["print_run", "layer"], maintain_order=True).agg(
    pl.col("time_utc").min().alias("start_utc"),
    (pl.col("time_utc") + pl.duration(microseconds=(pl.col("dur_s") * 1e6).cast(pl.Int64))).max().alias("end_utc"),
    pl.len().alias("n_rows"),
    pl.col("dur_s").sum().alias("run_s"),
    pl.col("dur_s").filter(wm).sum().alias("weld_s"),
    (pl.col("arc_voltage_V") * pl.col("dur_s")).filter(wm).sum().alias("v_x_dt"),
    (pl.col("arc_voltage_V") ** 2 * pl.col("dur_s")).filter(wm).sum().alias("v2_x_dt"),
    (pl.col("current_A") * pl.col("dur_s")).filter(wm).sum().alias("i_x_dt"),
    (pl.col("tcp_speed") * pl.col("dur_s")).filter(wm).sum().alias("dist_mm"),
    (pl.col("arc_voltage_V") * pl.col("current_A") * pl.col("dur_s")).filter(wm).sum().alias("energy_J"),
    ((pl.col("arc_voltage_V") - pl.col("avc_voltage_set_V")).abs() * pl.col("dur_s")).filter(wm).sum().alias("abs_dev_x_dt"),
    pl.col("arc_start").sum().alias("n_arc_starts"),
    pl.col("arc_start_failure").sum().alias("n_arc_start_failures"),
    pl.col("tcp_z_mm").filter(wm).first().alias("z_start_mm"),
    pl.col("tcp_z_mm").filter(wm).last().alias("z_end_mm"),
    pl.col("z_correction_mm").last().alias("z_correction_end_mm"),
    pl.col("z_correction_mm").max().alias("z_correction_max_mm"),
    pl.col("avc_voltage_set_V").mean().alias("avc_set_V_mean"),
    pl.col("current_peak_set_A").last().alias("current_peak_set_A"),
    pl.col("current_base_set_A").last().alias("current_base_set_A"),
    pl.col("pulse_freq_set_Hz").last().alias("pulse_freq_set_Hz"),
    pl.col("wire_feed_set_rpm").last().alias("wire_feed_set_rpm"),
    (pl.col("wire_feed_set_rpm").filter(wm) == 0).any().alias("wire_feed_zero_while_welding"),
    pl.col("is_welding").any().alias("has_welding"),
).sort("start_utc"))

def _wq(x, wt, q):
    o = np.argsort(x); x, wt = x[o], wt[o]; c = np.cumsum(wt)
    return float(x[min(np.searchsorted(c, q * c[-1]), len(x) - 1)]) if len(x) and c[-1] > 0 else None

pq = []
for (run, layer), g in r.filter(wm).group_by(["print_run", "layer"]):
    x, wt = g["arc_voltage_V"].to_numpy(), g["dur_s"].to_numpy()
    pq.append({"print_run": run, "layer": layer, "v_p05": _wq(x, wt, .05), "v_p95": _wq(x, wt, .95)})
pq = pl.DataFrame(pq, schema={"print_run": pl.Int64, "layer": pl.Int64, "v_p05": pl.Float64, "v_p95": pl.Float64}) if pq else \
     pl.DataFrame(schema={"print_run": pl.Int64, "layer": pl.Int64, "v_p05": pl.Float64, "v_p95": pl.Float64})

fl = (agg.join(pq, on=["print_run", "layer"], how="left").with_columns(
        (pl.col("v_x_dt") / pl.col("weld_s")).alias("arc_voltage_mean_V"),
        (pl.col("i_x_dt") / pl.col("weld_s")).alias("current_mean_A_approx"),
        (pl.col("dist_mm") / pl.col("weld_s")).alias("speed_mean_mm_s"),
        (pl.col("abs_dev_x_dt") / pl.col("weld_s")).alias("abs_dev_from_avc_set_V"),
        (pl.col("weld_s") / pl.col("run_s")).alias("arc_on_ratio"),
        (pl.col("energy_J") / pl.col("dist_mm") / 1000.0).alias("heat_input_kJ_per_mm_approx"),
        (pl.col("z_end_mm") - pl.col("z_start_mm")).alias("z_delta_mm"),
        (pl.col("end_utc") - pl.col("start_utc")).dt.total_microseconds().truediv(1e6).alias("layer_duration_s"),
    ).with_columns(pl.col("arc_voltage_mean_V", "current_mean_A_approx", "speed_mean_mm_s", "abs_dev_from_avc_set_V",
                       "heat_input_kJ_per_mm_approx").fill_nan(None)
    ).with_columns(
        (pl.col("v2_x_dt") / pl.col("weld_s") - pl.col("arc_voltage_mean_V") ** 2).clip(lower_bound=0).sqrt().alias("arc_voltage_std_V"),
        (pl.col("energy_J") / pl.col("weld_s")).alias("power_mean_W_approx"),
    ).with_columns(pl.col("arc_voltage_std_V", "power_mean_W_approx").fill_nan(None)))
# inter-layer dwell = gap between the end of the previous (run, layer) block and the start of this one
# (null when two layer blocks interleave in time, e.g. the robot restarts and the layer counter jumps 1 -> 0 -> 1)
fl = fl.with_columns(((pl.col("start_utc") - pl.col("end_utc").shift(1)).dt.total_microseconds() / 1e6).round(3).alias("gap_before_s")
                     ).with_columns(pl.when(pl.col("gap_before_s") >= 0).then(pl.col("gap_before_s")).otherwise(None).alias("gap_before_s"))

# robust anomaly screening (modified z-score = 0.6745 * (x - median) / MAD) on weld-fragment-filtered layers
def _robust_z(col):
    ok = fl.filter(pl.col("weld_s") >= MIN_WELD_S_FOR_ANOMALY)[col].drop_nulls().to_numpy()
    if len(ok) < 5: return pl.lit(None, dtype=pl.Float64)
    med = np.median(ok); mad = np.median(np.abs(ok - med))
    if mad == 0: return pl.lit(None, dtype=pl.Float64)
    return pl.when(pl.col("weld_s") >= MIN_WELD_S_FOR_ANOMALY).then(0.6745 * (pl.col(col) - med) / mad).otherwise(None)
fl = fl.with_columns(_robust_z("arc_voltage_std_V").alias("z_voltage_std"),
                     _robust_z("speed_mean_mm_s").alias("z_speed_mean"),
                     _robust_z("heat_input_kJ_per_mm_approx").alias("z_heat_input"))
fl = fl.with_columns(
    pl.any_horizontal(pl.col("z_voltage_std").abs() > ANOMALY_Z, pl.col("z_speed_mean").abs() > ANOMALY_Z,
                      pl.col("z_heat_input").abs() > ANOMALY_Z).fill_null(False).alias("is_anomaly_candidate"),
    pl.lit(PRINT_ID).alias("print_id"),
    pl.when(pl.col("print_run").is_not_null()).then(pl.lit(PRINT_ID) + pl.lit("|R") + pl.col("print_run").cast(pl.String).str.zfill(2)).alias("run_key"),
    pl.lit("current_A is 5 Hz-sampled from a 25 Hz pulse: *_approx columns are indicators, not calibrated values").alias("kpi_note"))
fl = fl.drop("v_x_dt", "v2_x_dt", "i_x_dt", "abs_dev_x_dt", strict=False)
# keep dist_mm / energy_J / weld_s as additive building blocks for DAX re-aggregation across runs
write_table("fact_layer", fl, predicate=pred)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "jupyter_python"
# META }

# CELL ********************

# ---- fact_arc_event: continuous welding episodes ----------------------------------------------------------------
ep = (w.with_columns((pl.col("is_welding") != pl.col("is_welding").shift(1)).fill_null(True).cum_sum().alias("ep"))
        .with_columns((pl.col("time_utc").shift(-1)).alias("next_t")))
ae = (ep.filter(pl.col("is_welding")).group_by("ep", maintain_order=True).agg(
        pl.col("time_utc").min().alias("start_utc"),
        pl.col("next_t").max().alias("end_utc"),
        pl.col("print_run").first().alias("print_run"),
        pl.col("layer").first().alias("layer_start"), pl.col("layer").last().alias("layer_end"),
        pl.col("dur_s").sum().alias("duration_s"),
        (pl.col("arc_voltage_V") * pl.col("dur_s")).sum().alias("v_x_dt"),
        (pl.col("current_A") * pl.col("dur_s")).sum().alias("i_x_dt"),
        pl.len().alias("n_rows"))
      .with_columns((pl.col("v_x_dt") / pl.col("duration_s")).alias("arc_voltage_mean_V"),
                    (pl.col("i_x_dt") / pl.col("duration_s")).alias("current_mean_A_approx"),
                    pl.lit(PRINT_ID).alias("print_id"))
      .drop("v_x_dt", "i_x_dt", "ep").sort("start_utc").with_row_index("arc_event_id", offset=1)
      .with_columns(pl.col("arc_event_id").cast(pl.Int64), run_key()))
write_table("fact_arc_event", ae, predicate=pred)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "jupyter_python"
# META }

# CELL ********************

# ---- fact_setpoint_change: real operator changes + response window ---------------------------------------------
OPERATOR_TUNING = ["Corriente_pico_t", "Corriente_segunda_t", "hz_t", "voltage_AVC_t", "vel_extrusion_t", "babystepping_z_t"]
ch = setp.filter(pl.col("is_change") & ~pl.col("is_initial")).sort("time_utc")
t_ns = w["time_utc"].dt.epoch("us").to_numpy(); V = w["arc_voltage_V"].to_numpy(); D = w["dur_s"].to_numpy(); M = w["is_welding"].to_numpy()
def _wmean(lo_us, hi_us):
    i, j = np.searchsorted(t_ns, lo_us), np.searchsorted(t_ns, hi_us)
    m = M[i:j]; d = D[i:j][m]
    return float((V[i:j][m] * d).sum() / d.sum()) if d.sum() > 0 else None
rows = []
for t, in zip(ch["time_utc"].dt.epoch("us").to_list()):
    rows.append((_wmean(t - int(RESPONSE_WINDOW_S * 1e6), t), _wmean(t, t + int(RESPONSE_WINDOW_S * 1e6))))
ch = ch.with_columns(pl.Series("arc_voltage_before_V", [a for a, b in rows], dtype=pl.Float64),
                     pl.Series("arc_voltage_after_V", [b for a, b in rows], dtype=pl.Float64))
ch = (ch.join_asof(w.select("time_utc", "print_run", "layer", "task_state", "is_welding"), on="time_utc", strategy="backward")
        .with_columns((pl.col("value") - pl.col("prev_value")).alias("delta"),
                      pl.col("signal").is_in(OPERATOR_TUNING).alias("is_operator_tuning"),
                      (pl.col("arc_voltage_after_V") - pl.col("arc_voltage_before_V")).alias("arc_voltage_delta_V"))
        .rename({"value": "new_value"}).drop("is_change", "is_initial").with_columns(run_key()))
write_table("fact_setpoint_change", ch, predicate=pred)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "jupyter_python"
# META }

# CELL ********************

# ---- dimensions ------------------------------------------------------------------------------------------------------
dim_run = (runs.join(
    fps.filter(pl.col("print_run").is_not_null()).group_by("print_run").agg(
        pl.col("layer").min().alias("first_layer"), pl.col("layer").max().alias("last_layer"),
        pl.col("dur_s").filter(pl.col("is_welding")).sum().alias("weld_s")), on="print_run", how="left")
    .with_columns((pl.col("end_utc") - pl.col("start_utc")).dt.total_microseconds().truediv(1e6).alias("duration_s"),
                  (pl.col("source") != "postgres").alias("window_is_derived_from_signals"),
                  run_key()))
write_table("dim_run", dim_run.rename({"start_utc": "run_start_utc", "end_utc": "run_end_utc"}), predicate=pred)

allfps = read_table("fact_process_sample")      # dimensions are shared across prints -> built from ALL prints
write_table("dim_layer", allfps["layer"].unique().sort().to_frame())

UNCONFIRMED = {"AVC_Lorch_r", "Extraccion", "Habilitar_Robot"}            # dictionary: meaning not confirmed / to be confirmed
NOT_A_MEASUREMENT = {"AVC_Voltage_r"}                                      # echo of the setpoint
dsig = (sigdict.rename({"field": "signal_key", "in_cleaned_csv": "cleaned_column"}).drop("_ingest_ts")
        .with_columns(pl.col("signal_key").is_in(list(UNCONFIRMED)).alias("meaning_unconfirmed"),
                      pl.col("signal_key").is_in(list(NOT_A_MEASUREMENT)).alias("is_setpoint_echo"))
        .with_columns((~pl.col("meaning_unconfirmed") & ~pl.col("is_setpoint_echo")).alias("allowed_in_kpis")))
write_table("dim_signal", dsig)

obs = allfps.group_by("arc_state_code", "arc_phase", "is_welding").agg(pl.len().alias("rows_observed"), pl.col("dur_s").sum().alias("seconds_observed")).sort("arc_state_code")
write_table("dim_arc_state", obs.with_columns(
    pl.when(pl.col("arc_phase") == "undocumented").then(pl.lit("NOT in data dictionary - confirm with customer"))
      .when(pl.col("arc_state_code").is_in([8559, 9071, 0])).then(pl.lit("data dictionary"))
      .otherwise(pl.lit("as labelled in provided cleaned.csv")).alias("mapping_source")))

dd = allfps.select("date_utc").unique().sort("date_utc").with_columns(
    pl.col("date_utc").dt.year().alias("year"), pl.col("date_utc").dt.month().alias("month"), pl.col("date_utc").dt.strftime("%Y-%m-%d").alias("date_label"))
write_table("dim_date", dd)

for t in ("fact_process_sample", "fact_layer"):
    maintain_table(t)
print("Gold ready.")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "jupyter_python"
# META }
