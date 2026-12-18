# Prompt: Implement the WAAM print dataset in Microsoft Fabric

Copy everything below the line into Claude (or Copilot / another LLM) as a single prompt.

---

## ROLE
Act as a senior Microsoft Fabric data engineer and solution architect (OneLake, Lakehouse, Spark/Python notebooks, Data Factory, Real-Time Intelligence, Direct Lake, Power BI), with industrial/IoT time-series experience. Be precise, opinionated and cost-conscious. Where a choice is made, state the reason in one line.

## CUSTOMER USE CASE
A research cell (CIM-UPC) runs Wire Arc Additive Manufacturing (WAAM): a robot moves a welding torch, wire feeders push wire into the arc, and a part is built layer by layer. A PLC controls the power source and feeders; the operator changes setpoints from a dashboard.

Sources today:
- **InfluxDB** – time-series signals (PLC, robot, operator UI), about 5 Hz, logged on change.
- **PostgreSQL** – plan, setup, part, `print_run`, layers, test results.
- **MinIO** – files and images (pipeline in development).
- **Camera** – melt-pool video. **Out of scope for phase 1.** The future goal is closed-loop control with computer vision, so design for it but do not build it.

Linkage rule: every robot start opens a `print_run` with start/end time; signals belong to the run whose time window contains them.

## SAMPLE DATA PROVIDED (one print, 14 Jul 2026, 119 layers, ~2 h, 15 runs)
| File | Shape / content |
|---|---|
| `raw.csv` | InfluxDB export, **long format** `_time,_measurement,_field,_value`; ~321k rows, 48 fields; measurements: `robot` (~207k), `plc` (~114k), `process_control_ui` (~0.6k). Values are all float. |
| `cleaned.csv` | **Wide**, 82,123 rows × 20 columns, 15 core signals on one timeline (`time_utc, t_window_s, print_run, layer, task_state, arc_state_code, arc_phase, is_welding, arc_voltage_V, current_A, tcp_x/y/z_mm, tcp_speed, z_correction_mm, current_peak_set_A, current_base_set_A, pulse_freq_set_Hz, avc_voltage_set_V, wire_feed_set_rpm`). One row per change; a value holds until the next row. |
| `data_dictionary.xlsx` | Two sheets: `cleaned_dataset` (22 fields) and `raw` (48 fields) with unit, meaning, mapping to cleaned, notes. |
| `WAAM_data_overview.pdf/.docx` | 2-page overview of the cell, sources and linkage. |

Known facts and traps you MUST handle (from the dictionary and my profiling):
1. Timestamps are **UTC**; local = UTC + 2 h. Store UTC, expose local in the semantic layer.
2. Signals are **logged on change**: reconstruct a state with as-of / forward-fill, never plain averaging of rows.
3. `Real_current` is sampled at 5 Hz from a 25 Hz pulsed waveform, so it is **not** a true mean/RMS/peak. Never treat it as one; document this on every KPI that uses it.
4. `M1/M2_extru_speed_r`: 65336 means −200 (signed 16-bit overflow). Fix with a signed int16 cast.
5. `wire_feed_set_rpm` (`vel_extrusion_t`) is logged as 0 in layers 1–3 (under review). Flag it, do not impute it silently.
6. `Arc_state_r`: 8559 / 9071 = welding, 0 = off; 8800 = ready, arc off. `arc_phase` has an `undocumented` value (39 rows in cleaned) – quarantine and report it.
7. `Task_State`: 1 stopped, 2 paused, 3 running. `print_run` is empty when the robot is not running (3,404 null rows in cleaned).
8. `Start` re-sends all setpoints, so `process_control_ui` rows can repeat unchanged values. Deduplicate into a real setpoint-change event table.
9. `AVC_Voltage_r` is an echo of the setpoint, not a measurement. `AVC_Lorch_r`, `Extraccion`, `Habilitar_Robot` have unconfirmed meaning: keep them in Bronze/Silver, exclude from KPIs and list them under open questions.
10. Spanish-origin field names (e.g. `Corriente_pico_t`, `vel_extrusion_t`). Map to the English names via a `ref_signal` dimension built from the data dictionary.
11. Planning/setup values in PostgreSQL are illustrative: mark as such in the model.

## WHAT TO PRODUCE
Deliver a complete, implementable plan with working code. Use these sections in this order.

### 1. Architecture (one diagram + short rationale)
- OneLake with a **medallion Lakehouse** (Bronze / Silver / Gold) in **one workspace per environment** (dev, prod). Delta tables, `V-Order` on Gold only.
- Decide and justify **Lakehouse vs Eventhouse (KQL)** for the signals. My expectation: for a batch of ~320k rows per print, Lakehouse + Delta is cheapest; Eventhouse + Eventstream is only justified when continuous live ingestion or sub-minute dashboards are required. Present this as a decision table with the trigger that would change the choice, plus a "phase 2 live path" sketch.
- Ingestion per source, with the cheapest viable option stated:
  - InfluxDB → scheduled notebook calling the Influx HTTP/Flux export API into `Files/bronze/influx/` (Parquet, partitioned by date), incremental by watermark.
  - PostgreSQL → Fabric **mirroring** if supported for our Postgres flavour, otherwise incremental copy of the small tables by `updated_at`/`print_run_id`.
  - MinIO → OneLake **shortcut** (S3-compatible) so files and images are not copied; metadata only in Delta.
  - One-off CSV load for the sample files above (drag to `Files/`, then notebook).
- Semantic layer: **Direct Lake** semantic model on Gold, no Import refresh, no extra Warehouse unless I can show a need.

### 2. Data model
- Bronze: `bronze_signal_raw` (long, as exported; add `_ingest_ts`, `_source_file`, `_batch_id`), `bronze_pg_*`.
- Silver: `silver_signal_long` (typed, deduplicated, int16 fixed, signal names mapped), `silver_signal_wide` (as-of joined to a common event timeline, equivalent to `cleaned.csv` plus the other 33 fields where useful), `silver_setpoint_event`, `silver_print_run` (from PostgreSQL), `dq_quarantine`.
- Gold (star schema): `fact_process_sample` (grain: one row per change), `fact_layer` (grain: one row per run × layer), `fact_arc_event` (arc starts/stops), `fact_setpoint_change`, `dim_run`, `dim_layer`, `dim_signal`, `dim_arc_state`, `dim_date`/`dim_time`, `dim_part_setup`. Give columns, keys, and data types.
- Show the SQL/PySpark for the **run-window linkage** (signals → `print_run` by time window, as-of join, half-open interval `[start, end)`), and how late-arriving or overlapping windows are handled.

### 3. Transformations (code)
Write runnable notebook code for Bronze→Silver→Gold. Because the data is small, use **Fabric Python notebooks (2 vCores) with Polars or DuckDB** for the sample/batch path and give the PySpark version only for the scale-out case. Cover: long→wide pivot with as-of forward fill, signed int16 fix, state decoding, deduplication of repeated `Start` setpoints, `print_run` assignment, layer segmentation, idempotent `MERGE` upserts by (`print_run`, `time_utc`, `signal`), and `OPTIMIZE`/`VACUUM` policy.

### 4. Data quality and governance
- Rule list (completeness, range, monotonic time, allowed `arc_state_code`, `welding ⇒ current > 0`, `layer` non-decreasing within a run, wire-feed-zero flag for layers 1–3, undocumented arc phase). Each rule: severity, action (flag / quarantine / fail), where it runs.
- A DQ results table plus a Power BI DQ page. Lineage, naming conventions, sensitivity labels, OneLake/workspace roles, Git integration (Azure DevOps) and deployment pipelines dev → prod. Capture the open questions from item 9 above in a `ref_open_issue` table.

### 5. Analysis and KPIs (Gold measures + Power BI report)
Define each KPI with formula, grain and caveat:
- Arc-on time and arc-on ratio per layer/run; number of arc starts; arc-start failures.
- Arc-voltage stability per layer (mean, std, P5–P95), deviation from `avc_voltage_set_V`.
- Mean current and its **sampling caveat**; power = V × I; **heat input per length** = V × I / travel speed (flag as approximate because of 5 Hz sampling of a 25 Hz pulse).
- Travel speed consistency, layer duration, inter-layer dwell, torch Z progression vs layer (height-per-layer), `z_correction_mm` (operator babystepping) per layer.
- Setpoint change timeline vs process response (what did the operator change and what happened next).
- Anomaly screening per layer (robust z-score / IQR on voltage std, speed, Z step); a simple, explainable first version only.
Report pages: Run overview, Layer drill-through, Arc quality, Operator interventions, Data quality. Use Direct Lake, a small number of tested DAX measures, and downsample high-frequency series for visuals (e.g. per second or per layer) so visuals stay responsive.

### 6. ML/closed-loop readiness (design only, not built)
A `feat_layer` table that is ML-ready (one row per layer, labelled with run and setpoints), a place in OneLake for camera frames synchronised to voltage/current by timestamp, and the interface needed for later real-time scoring (Eventstream → Eventhouse → Activator). State what must be true before phase 2 starts.

### 7. COST-OPTIMISATION PLAN (mandatory, quantified where possible)
- Right-size: start on **F2** (or trial), scale to F4 only if the capacity metrics show sustained throttling. **Pause the capacity outside working hours** (schedule via Azure automation or Logic App) and consider a pay-as-you-go F SKU rather than a reserved one while usage is sporadic.
- Prefer **Python notebooks over Spark** for this volume; use a small Spark pool with a short idle timeout (and high-concurrency session sharing) only where needed.
- Avoid Dataflow Gen2 and Copy activity for row-level work; use them only where a connector is the only option.
- Avoid a Warehouse and Import-mode semantic models; use Lakehouse SQL endpoint + Direct Lake.
- Run schedules on change (incremental/watermark), not hourly full reloads; compact files (`OPTIMIZE`), avoid thousands of tiny files, partition only large tables (by date), not by run.
- Keep the Bronze file format as Parquet and retain raw exports on cheaper storage with a retention policy; shortcut instead of copy for MinIO.
- Eventhouse only in phase 2, with a retention/caching policy that keeps hot data short.
- Monitoring: Fabric Capacity Metrics app, CU budget per workload, an alert at 70% sustained utilisation.
- Finish with a **monthly cost estimate table** for phase 1 (F2 paused outside hours) versus phase 2 (live path), listing every assumption. Mark any price as "to verify against the current Azure pricing page".

### 8. Delivery plan
Phases with exit criteria (Phase 0 sample-data prototype → Phase 1 batch pipeline + report → Phase 2 live path + camera), a RACI, a risk register (top 8, with mitigations), and a testing checklist (row-count reconciliation Bronze↔Silver↔Gold, KPI spot checks against `cleaned.csv`, idempotent re-run test).

## OUTPUT RULES
- Be concrete: real table/column names from my files, real code, real folder structure (`Files/bronze/...`, `Tables/silver_...`), a notebook list with run order, and a pipeline orchestration order.
- Do not invent fields, units or meanings. Where the dictionary says "to be confirmed" or "under review", carry that caveat forward.
- Anything you are unsure about for Fabric (feature availability, mirroring support, pricing), flag with **VERIFY** rather than assuming.
- Finish with: (a) a prioritised build checklist for the first 2 weeks, (b) the 8 questions I should ask the customer before building.