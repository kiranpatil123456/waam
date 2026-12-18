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

# # nb_00 – Bootstrap sample data
# Copies the sample print (raw.csv, cleaned.csv, data dictionary) into the Lakehouse **Files/landing/** folder.
#
# **Why this notebook exists:** Fabric Git integration syncs *items* (Lakehouse, notebooks, ...), not the *data inside* a Lakehouse.
# Run this once after the first sync. Two ways to supply the files:
# 1. Set `GITHUB_RAW_BASE` below (public repo: `https://raw.githubusercontent.com/<org>/<repo>/<branch>`; private repo: also set `GITHUB_TOKEN` from a secret).
# 2. Or upload `data/sample/*` and `reference/signal_dictionary.csv` by hand into `Files/landing/` (Lakehouse explorer → Upload) and leave `GITHUB_RAW_BASE` empty.
#
# Re-running is safe: existing files are skipped unless `FORCE = True`.

# PARAMETERS CELL ********************

LAKEHOUSE_NAME = "lh_waam"
GITHUB_RAW_BASE = ""          # e.g. "https://raw.githubusercontent.com/<org>/waam-fabric/main"
GITHUB_TOKEN = ""             # private repos only. Do NOT hard-code: read it from Azure Key Vault instead.
FORCE = False
SAMPLE_FILES = {              # landing file name -> path inside the repo
    "raw.csv": "data/sample/raw.csv",
    "cleaned.csv": "data/sample/cleaned.csv",
    "data_dictionary.xlsx": "data/sample/data_dictionary.xlsx",
    "signal_dictionary.csv": "reference/signal_dictionary.csv",
}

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

def _download(rel_path, dest):
    url = f"{GITHUB_RAW_BASE.rstrip('/')}/{rel_path}"
    req = urllib.request.Request(url, headers={"Authorization": f"token {GITHUB_TOKEN}"} if GITHUB_TOKEN else {})
    with urllib.request.urlopen(req, timeout=120) as r, open(dest, "wb") as f:
        shutil.copyfileobj(r, f)

missing = []
for fname, rel in SAMPLE_FILES.items():
    if landing_exists(fname) and not FORCE:
        print(f"  skip (already in Files/landing): {fname}"); continue
    tmp = os.path.join(_TMP, fname)
    local_src = os.environ.get("WAAM_REPO_DIR")           # used by the local test only
    if local_src:
        shutil.copyfile(os.path.join(local_src, rel), tmp)
    elif GITHUB_RAW_BASE:
        _download(rel, tmp)
    else:
        missing.append(fname); continue
    local_to_landing(tmp, fname)
    print(f"  loaded {fname} ({os.path.getsize(tmp)/1e6:.1f} MB)")

if missing:
    raise RuntimeError("Files missing in Files/landing: " + ", ".join(missing) +
                       ". Set GITHUB_RAW_BASE (see top of notebook) or upload them manually, then re-run.")
print("Landing zone ready.")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "jupyter_python"
# META }
