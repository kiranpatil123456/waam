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

# # nb_99 – Orchestrator (run this one)
# Runs nb_01 → nb_02 → nb_03 → nb_04 (→ nb_05) in order with `notebookutils.notebook.run`.
# **Cost note:** a notebook-based orchestration uses no Data Factory pipeline activity runs and shares one small capacity. Schedule *this* notebook
# (Notebook → Schedule) - e.g. once a day after the print or on demand - and pause the capacity otherwise (see `docs/COST_OPTIMIZATION.md`).
# For multi-team / retry / alerting needs, wrap this notebook in a Data Factory pipeline later.

# PARAMETERS CELL ********************

LAKEHOUSE_NAME = "lh_waam"
PRINT_ID = "2026-07-14_print01"
BOOTSTRAP_SAMPLE_DATA = False      # True on the very first run (then nb_00 must have GITHUB_RAW_BASE set or files uploaded)
BUILD_SEMANTIC_MODEL = True
TIMEOUT_S = 1800

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "jupyter_python"
# META }

# CELL ********************

steps = ["nb_00_bootstrap_sample_data"] if BOOTSTRAP_SAMPLE_DATA else []
steps += ["nb_01_bronze_ingest", "nb_02_silver_transform", "nb_03_gold_model", "nb_04_data_quality"]
args = {"LAKEHOUSE_NAME": LAKEHOUSE_NAME, "PRINT_ID": PRINT_ID}
for s in steps:
    print(f"=== {s}")
    print(notebookutils.notebook.run(s, TIMEOUT_S, args if s != "nb_00_bootstrap_sample_data" else {"LAKEHOUSE_NAME": LAKEHOUSE_NAME}))
if BUILD_SEMANTIC_MODEL:
    try:
        print("=== nb_05_semantic_model")
        notebookutils.notebook.run("nb_05_semantic_model", TIMEOUT_S, {"LAKEHOUSE_NAME": LAKEHOUSE_NAME})
    except Exception as e:      # optional step: the data pipeline is already complete
        print("Semantic model step failed (optional) - build it manually, see docs/DEPLOYMENT.md:", e)
print("Pipeline finished.")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "jupyter_python"
# META }
