# Architecture

## Use case
WAAM (Wire Arc Additive Manufacturing) research cell at CIM-UPC: robot + welding torch + wire feeders, PLC-controlled; operator tunes setpoints. One print = ~2 h, 15 robot runs, 119 layers, 48 signals at ~5 Hz logged **on change**. Sources: InfluxDB (signals), PostgreSQL (plan/setup/runs/layers/tests – values illustrative), MinIO (files/images, pipeline in development), camera (**out of scope, phase 2**). See `WAAM_data_overview.pdf`.

## Phase-1 design (batch, built in this repo)
```
 InfluxDB export ─┐                      ┌──────────── OneLake (one Lakehouse: lh_waam) ────────────┐
 PostgreSQL*     ─┼─► Files/landing ──►  │ Bronze         Silver               Gold (star)          │ ─► Direct Lake
 MinIO (shortcut)─┘   (CSV drops)        │ bronze_*  ──►  silver_* (typed,  ──► fact_* / dim_*       │    semantic model ─► Power BI
                                         │                linked to runs)       + dq_result          │
                                         └──────────────────────────────────────────────────────────┘
   orchestration: nb_99 (notebooks, no pipeline) · compute: Python notebook (Polars + delta-rs) · * mirroring if supported
```
| Decision | Choice | Why |
|---|---|---|
| Storage | **One Lakehouse, Delta, medallion** | One print ≈ 320k raw rows (~18 MB). No Warehouse needed; SQL analytics endpoint is free with the Lakehouse. |
| Compute | **Python notebooks (Polars/delta-rs)**, not Spark | Spark session start/CU burn is wasted on MBs of data. Same code scales: swap Polars for Spark only past ~100M rows. |
| Orchestration | `nb_99` via `notebookutils.notebook.run` | Zero pipeline activity cost; trivial to read. Wrap in Data Factory only if you need retries/alerts across teams. |
| Serving | **Direct Lake** semantic model | No import refresh, no duplicate storage. |
| Idempotency | MERGE (Bronze), `predicate` overwrite per `print_id` (Silver/Gold) | Re-running a print never duplicates or touches other prints. |
| Item definition | Notebooks resolve `lh_waam` by name → no hard-wired GUIDs | Git sync into any workspace / dev→prod works without ID remapping. |

## Lakehouse vs Eventhouse (KQL)
| Question | Lakehouse + Delta (chosen) | Eventhouse + Eventstream |
|---|---|---|
| Ingest mode | batch per print / daily | continuous streaming |
| Dashboard latency | minutes | seconds |
| Cost profile | pay per notebook run, capacity can pause | always-on cache/ingestion CU |
| Fits now? | **Yes** – analysis happens after the print | Only when live monitoring is required |
| **Trigger to switch** | – | need sub-minute dashboards or closed-loop scoring during a print |

## Key modelling rules (from the data dictionary)
- Timestamps UTC; local = UTC+2 h in July (`LOCAL_TZ` parameter, Europe/Madrid).
- Logged-on-change ⇒ state is rebuilt by forward fill; **all averages are time-weighted** with `dur_s`.
- `Real_current` is a 5 Hz sample of a 25 Hz pulse ⇒ power/heat-input are *approximate indicators*.
- `M1/M2_extru_speed_r` 65336 ⇒ −200 (signed int16) – fixed in Silver, flagged in `silver_signal_long.was_int16_fixed`.
- `print_run` = window `[start, end)` in which the robot is running; taken from PostgreSQL when `bronze_pg_print_run` exists, otherwise derived from `Task_State = 3` (reproduces the customer's 15 runs exactly).
- Unconfirmed signals (`AVC_Lorch_r`, `Extraccion`, `Habilitar_Robot`) and the set-point echo `AVC_Voltage_r` are kept but excluded from KPIs (`dim_signal.allowed_in_kpis = false`).

## Phase 2 (design only, not built)
```
 PLC/robot ─► Eventstream ─► Eventhouse (hot, short retention) ─► Real-Time dashboard / Activator alerts
                  └────────► OneLake (Delta, shortcut) ─► same Gold model
 Camera ─► MinIO / OneLake Files (frames named by UTC timestamp) ─► feature extraction ─► feat_layer ─► model ─► setpoint advice
```
Preconditions before phase 2: (1) confirm open issues OI-01…OI-08 in `ref_open_issue`; (2) camera ↔ voltage/current time sync accuracy; (3) agreed latency target; (4) per-layer labels (quality outcome) from PostgreSQL test results; (5) a safe command path to the robot/PLC (out of Fabric's scope).
