# %% [markdown]
# # nb_00 – Bootstrap sample data
# Copies the sample print (raw.csv, cleaned.csv, data dictionary) into the Lakehouse **Files/landing/** folder.
#
# **Why this notebook exists:** Fabric Git integration syncs *items* (Lakehouse, notebooks, ...), not the *data inside* a Lakehouse.
# Run this once after the first sync. Two ways to supply the files:
# 1. Set `GITHUB_RAW_BASE` below (public repo: `https://raw.githubusercontent.com/<org>/<repo>/<branch>`; private repo: also set `GITHUB_TOKEN` from a secret).
# 2. Or upload `data/sample/*` and `reference/signal_dictionary.csv` by hand into `Files/landing/` (Lakehouse explorer → Upload) and leave `GITHUB_RAW_BASE` empty.
#
# Re-running is safe: existing files are skipped unless `FORCE = True`.

# %% [parameters]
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

# %%
@@PRELUDE@@

# %%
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
