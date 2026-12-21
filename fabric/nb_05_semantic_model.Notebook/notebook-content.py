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

# # nb_05 – Direct Lake semantic model (optional, VERIFY on first run)
# Creates (or overwrites) the semantic model **WAAM_Semantic_Model** on the Gold tables in **Direct Lake** mode, adds relationships and the DAX measures.
# Direct Lake = no data import and no refresh cost: the model reads the Delta files in OneLake directly.
# Uses the open-source `semantic-link-labs` package (installed below). **This notebook is the least portable part of the repo** - it relies on
# `sempy_labs` APIs that change between releases; if a call fails, build the model manually from `docs/DEPLOYMENT.md` §6 (5 minutes) – everything upstream is unaffected.

# PARAMETERS CELL ********************

LAKEHOUSE_NAME = "lh_waam"
MODEL_NAME = "WAAM_Semantic_Model"
OVERWRITE = True

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "jupyter_python"
# META }

# CELL ********************

%pip install -q semantic-link-labs 

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "jupyter_python"
# META }

# CELL ********************

import sempy.fabric as fabric
import sempy_labs as labs
from sempy_labs.directlake import generate_direct_lake_semantic_model
from sempy_labs.tom import connect_semantic_model
import inspect

TABLES = ["fact_process_sample", "fact_layer", "fact_arc_event", "fact_setpoint_change",
          "dim_run", "dim_layer", "dim_signal", "dim_arc_state", "dim_date", "dq_result", "dq_quarantine", "ref_open_issue"]
workspace = fabric.resolve_workspace_name()

_sig = inspect.signature(generate_direct_lake_semantic_model)
print("installed signature:", _sig)
_kw = {"dataset": MODEL_NAME, "workspace": workspace, "overwrite": OVERWRITE, "refresh": False}
_kw["tables" if "tables" in _sig.parameters else "lakehouse_tables"] = TABLES
_kw["source" if "source" in _sig.parameters else "lakehouse"] = LAKEHOUSE_NAME
if "source_type" in _sig.parameters: _kw["source_type"] = "Lakehouse"
generate_direct_lake_semantic_model(**{k: v for k, v in _kw.items() if k in _sig.parameters})
print("model created:", MODEL_NAME)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "jupyter_python"
# META }

# CELL ********************

RELATIONSHIPS = [  # (many side table, column, one side table, column)
    ("fact_process_sample", "run_key", "dim_run", "run_key"), ("fact_layer", "run_key", "dim_run", "run_key"),
    ("fact_arc_event", "run_key", "dim_run", "run_key"), ("fact_setpoint_change", "run_key", "dim_run", "run_key"),
    ("fact_process_sample", "layer", "dim_layer", "layer"), ("fact_layer", "layer", "dim_layer", "layer"),
    ("fact_setpoint_change", "layer", "dim_layer", "layer"),
    ("fact_process_sample", "arc_state_code", "dim_arc_state", "arc_state_code"),
    ("fact_process_sample", "date_utc", "dim_date", "date_utc"),
    ("fact_setpoint_change", "signal", "dim_signal", "signal_key"),
]
MEASURES = {   # table -> {name: (DAX, format)}
    "fact_layer": {
        "Weld Time (s)": ("SUM(fact_layer[weld_s])", "#,0.0"),
        "Run Time (s)": ("SUM(fact_layer[run_s])", "#,0.0"),
        "Arc-on Ratio": ("DIVIDE([Weld Time (s)], [Run Time (s)])", "0.0%"),
        "Arc Starts": ("SUM(fact_layer[n_arc_starts])", "#,0"),
        "Arc Start Failures": ("SUM(fact_layer[n_arc_start_failures])", "#,0"),
        "Arc Start Failure Rate": ("DIVIDE([Arc Start Failures], [Arc Starts])", "0.0%"),
        "Heat Input (kJ/mm, approx)": ("DIVIDE(SUM(fact_layer[energy_J]), SUM(fact_layer[dist_mm]) * 1000)", "0.000"),
        "Mean Travel Speed (mm/s)": ("DIVIDE(SUM(fact_layer[dist_mm]), [Weld Time (s)])", "0.0"),
        "Mean Power (W, approx)": ("DIVIDE(SUM(fact_layer[energy_J]), [Weld Time (s)])", "#,0"),
        "Arc Voltage Std (V) avg layers": ("AVERAGE(fact_layer[arc_voltage_std_V])", "0.00"),
        "Anomaly Candidate Layers": ("CALCULATE(COUNTROWS(fact_layer), fact_layer[is_anomaly_candidate] = TRUE())", "#,0"),
        "Layer Duration (s)": ("SUM(fact_layer[layer_duration_s])", "#,0"),
    },
    "dq_result": {
        "DQ Failed Rules": ("CALCULATE(COUNTROWS(dq_result), dq_result[status] = \"FAIL\")", "#,0"),
        "DQ Warnings": ("CALCULATE(COUNTROWS(dq_result), dq_result[status] = \"WARN\")", "#,0"),
    },
    "fact_setpoint_change": {
        "Operator Setpoint Changes": ("CALCULATE(COUNTROWS(fact_setpoint_change), fact_setpoint_change[is_operator_tuning] = TRUE())", "#,0"),
    },
}
with connect_semantic_model(dataset=MODEL_NAME, workspace=workspace, readonly=False) as tom:
    for ft, fc, tt, tc in RELATIONSHIPS:
        try:
            tom.add_relationship(from_table=ft, from_column=fc, to_table=tt, to_column=tc, from_cardinality="Many", to_cardinality="One")
        except Exception as e:
            print(f"relationship {ft}[{fc}] -> {tt}[{tc}] skipped: {e}")
    for tbl, ms in MEASURES.items():
        for name, (dax, fmt) in ms.items():
            tom.add_measure(table_name=tbl, measure_name=name, expression=dax, format_string=fmt)
    tom.model.Tables["fact_process_sample"].IsHidden = False
labs.refresh_semantic_model(dataset=MODEL_NAME, workspace=workspace) if hasattr(labs, "refresh_semantic_model") else None
print("Semantic model ready:", MODEL_NAME)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "jupyter_python"
# META }
