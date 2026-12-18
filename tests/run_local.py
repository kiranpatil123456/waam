"""Executes the *shipped* notebook code (notebooks_src) against a throw-away local 'Lakehouse' folder - no Fabric needed."""
import os, sys, re, shutil, tempfile, runpy, time
from pathlib import Path
sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "tools"))
import build_fabric_items as B

ROOT = B.ROOT
def run_notebook(name, lake_root, extra_globals=None):
    os.environ["WAAM_LOCAL_ROOT"] = str(lake_root); os.environ["WAAM_REPO_DIR"] = str(ROOT)
    prelude = (B.SRC / "_prelude.py").read_text(encoding="utf-8").strip("\n")
    cells = B.expand(B.parse(B.SRC / f"{name}.py"), prelude)
    g = {"__name__": "__main__"}
    for kind, text in cells:
        if kind == "markdown": continue
        t0 = time.time()
        exec(compile(text, f"{name}", "exec"), g)
    return g

PIPELINE = ["nb_00_bootstrap_sample_data", "nb_01_bronze_ingest", "nb_02_silver_transform", "nb_03_gold_model", "nb_04_data_quality"]
def run_pipeline(lake_root):
    for n in PIPELINE:
        print(f"\n=== {n}"); run_notebook(n, lake_root)

if __name__ == "__main__":
    lake = Path(sys.argv[1] if len(sys.argv) > 1 else tempfile.mkdtemp(prefix="waam_lake_"))
    if lake.exists() and "--keep" not in sys.argv: shutil.rmtree(lake)
    run_pipeline(lake); print("\nlocal lakehouse:", lake)
