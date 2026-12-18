# KPI definitions

All KPIs are computed in `nb_03_gold_model` into `fact_layer` (grain: print_run × layer) and re-aggregated by DAX measures that use the additive building blocks (`weld_s`, `run_s`, `dist_mm`, `energy_J`) – never averages of averages.

> **Caveat on every current/power/heat-input KPI:** `current_A` is sampled at ~5 Hz from a 25 Hz pulsed waveform; it is not a true mean, RMS or peak. Columns/measures marked *approx* are for comparing layers, not calibrated process values.

| KPI | Definition | Where | Caveat |
|---|---|---|---|
| Run time | Σ `dur_s` of rows in the run×layer | `run_s` | dur_s = time to the next logged change |
| Weld time / Arc-on ratio | Σ `dur_s` where `is_welding`; ÷ run time | `weld_s`, `arc_on_ratio` | `is_welding` ⇔ `arc_state_code ∈ {8559, 9071}` |
| Arc starts | rows where `is_welding` turns true | `n_arc_starts` | equals `fact_arc_event` rows |
| Arc-start failures | an `arc_starting` episode that ends without `welding` | `n_arc_start_failures` | based on codes labelled in `cleaned.csv` |
| Arc voltage mean / std / P5 / P95 | time-weighted over welding rows | `arc_voltage_*`, `v_p05`, `v_p95` | std is time-weighted |
| Deviation from AVC target | time-weighted mean of \|V − `avc_voltage_set_V`\| | `abs_dev_from_avc_set_V` | AVC set value is the *UI* setpoint |
| Mean current, mean power | time-weighted I; Σ(V·I·dt)/Σdt | `current_mean_A_approx`, `power_mean_W_approx` | sampling caveat |
| Mean travel speed | Σ(speed·dt)/Σdt while welding | `speed_mean_mm_s` | |
| Heat input | Σ(V·I·dt) / Σ(speed·dt) ÷ 1000 → kJ/mm | `heat_input_kJ_per_mm_approx` | sampling caveat |
| Z progression | last − first `tcp_z_mm` while welding | `z_delta_mm` | |
| Operator babystepping | `z_correction_mm` last / max in layer | `z_correction_end_mm`, `z_correction_max_mm` | |
| Layer duration / dwell | end − start of the block; gap to previous block | `layer_duration_s`, `gap_before_s` | gap is null when blocks interleave (layer counter jumps after restarts) |
| Setpoint change response | time-weighted arc voltage 30 s before / after a real change | `fact_setpoint_change` | only when welding in the window |
| Anomaly candidate | robust z (0.6745·(x − median)/MAD) > 3.5 on voltage std, speed or heat input, for layers with ≥ 10 s welding | `is_anomaly_candidate` | screening only – first-layer ramp-up is expected to flag |

DAX measures created by `nb_05`: Weld Time (s), Run Time (s), Arc-on Ratio, Arc Starts, Arc Start Failures, Arc Start Failure Rate, Heat Input (kJ/mm, approx), Mean Travel Speed (mm/s), Mean Power (W, approx), Arc Voltage Std (V) avg layers, Anomaly Candidate Layers, Layer Duration (s), DQ Failed Rules, DQ Warnings, Operator Setpoint Changes.
