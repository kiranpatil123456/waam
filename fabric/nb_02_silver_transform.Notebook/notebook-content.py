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

# # nb_02 – Silver transform
# Bronze → clean, typed, linked tables:
# | Table | Content |
# |---|---|
# | `silver_signal_long` | every signal (48 fields), typed, de-duplicated, signed-int16 fixed, English names |
# | `silver_signal_wide` | the 15 core signals on one timeline, **one row per change, value held until next row** (same definition as `cleaned.csv`) + `print_run`, `arc_phase`, `is_welding` |
# | `silver_print_run` | run windows `[start, end)` – from PostgreSQL if present, otherwise derived from robot `Task_State` |
# | `silver_setpoint_event` | operator-dashboard (`process_control_ui`) events with `is_change` (de-duplicates the "Start re-sends all setpoints" noise) |
# Logged-on-change data is **never averaged row-wise**: states are rebuilt by forward fill, and every row carries the duration it holds (`dur_s`, in Gold).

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
WINDOW_START_UTC = "2026-07-14T10:55:00Z"   # analysis window start (as in cleaned.csv); "" = first moment all core signals have a value
USE_PG_RUNS = True                            # use bronze_pg_print_run when it exists (columns: print_run, start_time, end_time)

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

# ---- reference constants (source: data_dictionary.xlsx and the provided cleaned.csv) ----
CORE_MAP = {  # raw InfluxDB field -> cleaned.csv column
    "Numero_capas_r": "layer", "Task_State": "task_state", "Arc_state_r": "arc_state_code",
    "Arc_voltage_r": "arc_voltage_V", "Real_current": "current_A",
    "tcp_x_r": "tcp_x_mm", "tcp_y_r": "tcp_y_mm", "tcp_z_r": "tcp_z_mm", "TCP_SPEED_r": "tcp_speed",
    "Babystepping_r": "z_correction_mm",
    "Corriente_pico_t": "current_peak_set_A", "Corriente_segunda_t": "current_base_set_A",
    "hz_t": "pulse_freq_set_Hz", "voltage_AVC_t": "avc_voltage_set_V", "vel_extrusion_t": "wire_feed_set_rpm",
}
CORE_COLS = list(CORE_MAP.values())
INT_COLS = ["layer", "task_state", "arc_state_code"]
SIGNED16_FIELDS = ["M1_extru_speed_r", "M2_extru_speed_r"]       # dictionary: 65336 = -200 (signed 16-bit)
ARC_PHASE = {  # arc_state_code -> phase. 8559/9071 = welding, 0 = off (dictionary); other codes as observed in cleaned.csv
    **{c: "welding" for c in (8559, 9071)}, 0: "off",
    **{c: "ready_arc_off" for c in (8800, 8804, 9060, 8292, 8288)},
    **{c: "arc_starting" for c in (9063, 8551, 9062)},
}
WELDING_CODES = (8559, 9071)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "jupyter_python"
# META }

# CELL ********************

bronze = read_table("bronze_signal_raw").filter(pl.col("print_id") == PRINT_ID)
assert bronze.height > 0, f"no Bronze rows for print_id={PRINT_ID}; run nb_01 first"

# ---- silver_signal_long -------------------------------------------------------------------------------
long = (bronze.select("print_id", pl.col("_time").alias("time_utc"), pl.col("_measurement").alias("measurement"),
                      pl.col("_field").alias("field"), pl.col("_value").alias("value_raw"))
        .unique(["print_id", "time_utc", "field"], keep="last", maintain_order=True)
        .with_columns(
            pl.when(pl.col("field").is_in(SIGNED16_FIELDS) & (pl.col("value_raw") > 32767))
              .then(pl.col("value_raw") - 65536).otherwise(pl.col("value_raw")).alias("value"),
            pl.col("field").replace_strict(CORE_MAP, default=None).alias("clean_name"))
        .with_columns((pl.col("value") != pl.col("value_raw")).alias("was_int16_fixed"))
        .sort("time_utc", "field"))
print(f"signed-int16 corrections: {long['was_int16_fixed'].sum()}")
write_table("silver_signal_long", long, predicate=f"print_id = '{PRINT_ID}'")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "jupyter_python"
# META }

# CELL ********************

# ---- silver_signal_wide: union of change times of the 15 core signals, forward-filled ------------------
core = long.filter(pl.col("clean_name").is_not_null())
wide = (core.pivot(on="clean_name", index="time_utc", values="value", aggregate_function="last")
            .sort("time_utc")
            .select("time_utc", *[c for c in CORE_COLS if c in core["clean_name"].unique().to_list()]))
missing_signals = [c for c in CORE_COLS if c not in wide.columns]
assert not missing_signals, f"core signals absent from the export: {missing_signals}"
wide = wide.select("time_utc", *CORE_COLS).with_columns(pl.col(CORE_COLS).forward_fill())

if WINDOW_START_UTC:
    t0 = datetime.fromisoformat(WINDOW_START_UTC.replace("Z", "+00:00"))
else:   # first moment every core signal has a value
    first_seen = core.group_by("clean_name").agg(pl.col("time_utc").min().alias("t")).get_column("t")
    t0 = first_seen.max()
t0 = pl.Series([t0]).cast(pl.Datetime("us", "UTC"))[0]
before = wide.filter(pl.col("time_utc") < t0)
inside = wide.filter(pl.col("time_utc") >= t0)
if before.height and (inside.height == 0 or inside["time_utc"][0] > t0):
    carry = before.tail(1).with_columns(pl.lit(t0).cast(pl.Datetime("us", "UTC")).alias("time_utc"))   # state carried into the window
    inside = pl.concat([carry, inside])
wide = inside.drop_nulls(CORE_COLS)
print(f"window start {t0}  rows={wide.height:,}")

# ---- run windows ----------------------------------------------------------------------------------------
if USE_PG_RUNS and table_exists("bronze_pg_print_run"):
    runs = (read_table("bronze_pg_print_run")
            .select(pl.col("print_run").cast(pl.Int64), pl.col("start_time").alias("start_utc"), pl.col("end_time").alias("end_utc"))
            .with_columns(pl.lit("postgres").alias("source")))
else:
    w = wide.select("time_utc", "task_state").with_columns(
        (pl.col("task_state") == 3).alias("run"),
        (pl.col("task_state") == 3).shift(1, fill_value=False).alias("prev_run"))
    starts = w.filter(pl.col("run") & ~pl.col("prev_run")).select(pl.col("time_utc").alias("start_utc"))
    # end of a run = time of the first later row where the robot is no longer running -> half-open [start, end)
    stops = w.filter(~pl.col("run") & pl.col("prev_run")).select(pl.col("time_utc").alias("end_utc"))
    last_t = wide["time_utc"].max()
    ends = [stops.filter(pl.col("end_utc") > s)["end_utc"].min() or last_t for s in starts["start_utc"]]
    runs = (starts.with_columns(pl.Series("end_utc", ends, dtype=pl.Datetime("us", "UTC")))
                  .with_row_index("print_run", offset=1).with_columns(pl.col("print_run").cast(pl.Int64),
                                                                      pl.lit("task_state").alias("source")))
runs = runs.sort("start_utc").with_columns(
    pl.lit(PRINT_ID).alias("print_id"),
    (pl.col("start_utc") < pl.col("end_utc").shift(1)).fill_null(False).alias("overlaps_previous"))
write_table("silver_print_run", runs, predicate=f"print_id = '{PRINT_ID}'")

# ---- link signals -> run: as-of join on window start, then enforce half-open end ------------------------
wide = (wide.sort("time_utc")
        .join_asof(runs.select("print_run", "start_utc", "end_utc").sort("start_utc"),
                   left_on="time_utc", right_on="start_utc", strategy="backward")
        .with_columns(pl.when(pl.col("time_utc") < pl.col("end_utc")).then(pl.col("print_run")).otherwise(None).alias("print_run"))
        .drop("start_utc", "end_utc"))

wide = wide.with_columns(*[pl.col(c).cast(pl.Int64) for c in INT_COLS])
wide = wide.with_columns(
    pl.col("arc_state_code").replace_strict(ARC_PHASE, default="undocumented", return_dtype=pl.String).alias("arc_phase"),
    pl.col("arc_state_code").is_in(list(WELDING_CODES)).alias("is_welding"),
    (((pl.col("time_utc") - pl.lit(t0)).dt.total_microseconds() / 1e6).round(3)).alias("t_window_s"),
    pl.lit(PRINT_ID).alias("print_id"),
).select("print_id", "time_utc", "t_window_s", "print_run", "layer", "task_state", "arc_state_code", "arc_phase",
         "is_welding", "arc_voltage_V", "current_A", "tcp_x_mm", "tcp_y_mm", "tcp_z_mm", "tcp_speed", "z_correction_mm",
         "current_peak_set_A", "current_base_set_A", "pulse_freq_set_Hz", "avc_voltage_set_V", "wire_feed_set_rpm")
write_table("silver_signal_wide", wide, predicate=f"print_id = '{PRINT_ID}'")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "jupyter_python"
# META }

# CELL ********************

# ---- silver_setpoint_event: operator dashboard events ----------------------------------------------------
ui = (long.filter(pl.col("measurement") == "process_control_ui").sort("field", "time_utc")
      .with_columns(pl.col("value").shift(1).over("field").alias("prev_value"))
      .with_columns((pl.col("prev_value").is_null() | (pl.col("value") != pl.col("prev_value"))).alias("is_change"),
                    pl.col("prev_value").is_null().alias("is_initial"))
      .select("print_id", "time_utc", pl.col("field").alias("signal"), "value", "prev_value", "is_change", "is_initial")
      .sort("time_utc", "signal"))
print(f"UI events: {ui.height}, real changes (excl. initial): {ui.filter(pl.col('is_change') & ~pl.col('is_initial')).height}")
write_table("silver_setpoint_event", ui, predicate=f"print_id = '{PRINT_ID}'")

for t in ("silver_signal_long", "silver_signal_wide"):
    maintain_table(t)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "jupyter_python"
# META }
