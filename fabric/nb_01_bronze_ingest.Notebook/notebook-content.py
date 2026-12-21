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

# # nb_01 – Bronze ingest
# Loads the InfluxDB export (long format) into **bronze_signal_raw** *as exported* (only the timestamp and value are typed) and the
# signal dictionary into **bronze_ref_signal_dictionary**. Uses a Delta **MERGE** on (print_id, _time, _measurement, _field), so
# loading the same export twice adds nothing (idempotent).
# Optional: PostgreSQL tables (print_run, layers, ...). **Preferred in production:** Fabric *mirroring* of PostgreSQL (zero pipeline CU).
# The block at the bottom is a small incremental-copy fallback and is **untested template code** (needs network access to the DB).

# PARAMETERS CELL ********************

LAKEHOUSE_NAME = "lh_waam"
PRINT_ID = "2026-07-14_print01"
RAW_FILE = "raw.csv"
PG_ENABLED = False
PG_HOST = ""; PG_DB = ""; PG_USER = ""
PG_PASSWORD_SECRET = ("https://<your-vault>.vault.azure.net/", "pg-password")   # (vault url, secret name)
PG_TABLES = {"print_run": "updated_at"}     # table -> watermark column

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "jupyter_python"
# META }

# CELL ********************

%pip install -U deltalake polars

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

src = landing_to_local(RAW_FILE)
raw = pl.read_csv(src, schema_overrides={"_value": pl.Float64}, try_parse_dates=False)
assert raw.columns[:4] == ["_time", "_measurement", "_field", "_value"], f"unexpected header: {raw.columns}"
raw = raw.with_columns(
    pl.col("_time").str.to_datetime(time_zone="UTC", time_unit="us").alias("_time"),
    pl.lit(PRINT_ID).alias("print_id"),
    pl.lit(utcnow().replace(tzinfo=timezone.utc)).dt.cast_time_unit("us").alias("_ingest_ts"),
    pl.lit(RAW_FILE).alias("_source_file"),
    pl.lit(f"{PRINT_ID}|{utcnow():%Y%m%dT%H%M%S}").alias("_batch_id"),
)
dups = raw.height - raw.unique(["print_id", "_time", "_measurement", "_field"]).height
print(f"rows={raw.height:,}  fields={raw['_field'].n_unique()}  time {raw['_time'].min()} -> {raw['_time'].max()}  duplicate keys={dups}")
raw = raw.unique(["print_id", "_time", "_measurement", "_field"], keep="last", maintain_order=True)
upsert_table("bronze_signal_raw", raw, keys=["print_id", "_time", "_measurement", "_field"])

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "jupyter_python"
# META }

# CELL ********************

sd = pl.read_csv(landing_to_local("signal_dictionary.csv"), infer_schema_length=0)   # all text
sd = sd.with_columns(pl.lit(utcnow().replace(tzinfo=timezone.utc)).dt.cast_time_unit("us").alias("_ingest_ts"))
write_table("bronze_ref_signal_dictionary", sd)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "jupyter_python"
# META }

# CELL ********************

if PG_ENABLED:
    # --- UNTESTED TEMPLATE: incremental copy of small PostgreSQL tables by watermark ---
    import subprocess, sys
    subprocess.run([sys.executable, "-m", "pip", "install", "-q", "psycopg[binary]"], check=True)
    import psycopg
    pwd = notebookutils.credentials.getSecret(*PG_PASSWORD_SECRET)
    with psycopg.connect(host=PG_HOST, dbname=PG_DB, user=PG_USER, password=pwd) as con:
        for tbl, wm_col in PG_TABLES.items():
            tgt = f"bronze_pg_{tbl}"
            wm = None
            if table_exists(tgt):
                wm = read_table(tgt)[wm_col].max()
            q = f"SELECT * FROM {tbl}" + (f" WHERE {wm_col} > %s" if wm else "")
            cur = con.execute(q, (wm,) if wm else None)
            cols = [d.name for d in cur.description]
            df = pl.DataFrame(cur.fetchall(), schema=cols, orient="row")
            if df.height:
                write_table(tgt, df) if wm is None else upsert_table(tgt, df, keys=[cols[0]])
else:
    print("PostgreSQL ingest disabled (PG_ENABLED=False) - print_run windows are derived from robot Task_State in Silver.")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "jupyter_python"
# META }

# CELL ********************

maintain_table("bronze_signal_raw")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "jupyter_python"
# META }
