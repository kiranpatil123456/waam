# Power BI report specification (build on `WAAM_Semantic_Model`, Direct Lake)

Use one slicer panel on every page: **print_id/run_key**, **layer** range, **is_welding**.

| Page | Visuals (fields) |
|---|---|
| 1 Run overview | Cards: Weld Time, Arc-on Ratio, Arc Starts, Failure Rate. Table `dim_run` (run window, first/last layer, weld_s). Timeline of runs. |
| 2 Layer drill-through | Line: `arc_voltage_mean_V`, `arc_voltage_std_V` by layer. Column: Heat Input (approx), Mean Travel Speed. Line: `z_delta_mm`, `z_correction_end_mm`. Drill-through to `fact_process_sample` (downsampled: use `time_local`, 1-second bucket). |
| 3 Arc quality | `fact_arc_event`: duration vs mean voltage scatter; Arc-start failures by layer; anomaly-candidate layers table (z-scores). |
| 4 Operator interventions | `fact_setpoint_change` where `is_operator_tuning`: timeline by `signal`, delta, before/after arc voltage. |
| 5 Data quality | `dq_result` (status colour), `dq_quarantine` count by code, `ref_open_issue`. |

Add a text box on pages 2–3: *"Current is sampled at 5 Hz from a 25 Hz pulse; power and heat input are approximate indicators."*
Do **not** plot raw 82k-row series unfiltered; filter to one layer or bucket to seconds.
