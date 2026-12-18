# WAAM print dataset → Microsoft Fabric (medallion Lakehouse, Direct Lake)

Wire Arc Additive Manufacturing (CIM-UPC): one print (14 Jul 2026, 119 layers, ~2 h, 48 signals) turned into a Fabric analytics solution.
**Connect this repo to a Fabric workspace → Lakehouse and notebooks are created automatically → run one notebook → Bronze/Silver/Gold tables, data-quality results and a Direct Lake model.**

## Repo map
| Path | Content |
|---|---|
| `fabric/` | **Fabric Git-integration items** (set *Git folder = `/fabric`*): `lh_waam.Lakehouse`, `nb_00…nb_05`, `nb_99` notebooks |
| `notebooks_src/` | Human-editable notebook sources + shared `_prelude.py` (the source of truth) |
| `notebooks_ipynb/` | Same notebooks as plain `.ipynb` (manual import fallback) |
| `tools/build_fabric_items.py` | Regenerates `fabric/` and `notebooks_ipynb/` from `notebooks_src/` (`--check` used by CI) |
| `data/sample/`, `reference/` | Sample print (`raw.csv`, `cleaned.csv`, data dictionary) and the signal dictionary as CSV |
| `tests/` | Runs the real notebook code locally on the sample and reconciles with `cleaned.csv` |
| `docs/` | `DEPLOYMENT.md` (start here), `ARCHITECTURE.md`, `DATA_MODEL.md` (generated), `DATA_QUALITY.md`, `KPI_DEFINITIONS.md`, `COST_OPTIMIZATION.md`, `POWERBI_REPORT_SPEC.md`, `DELIVERY_PLAN.md`, `PROMPT.md` (the original requirements prompt) |
| `scripts/capacity_pause_resume.sh` | Pause/resume the Fabric capacity (cost saving) |
| `.github/workflows/ci.yml` | CI: items in sync + end-to-end test |

## Quick start
1. Push this repo to GitHub. 2. Fabric: new workspace on a trial/F2 capacity → *Git integration* → GitHub → branch `main`, folder `/fabric`. 3. Open `nb_00_bootstrap_sample_data`, set `GITHUB_RAW_BASE` (or upload `data/sample/*` to `Files/landing`), run. 4. Run `nb_99_run_all`. Details and troubleshooting: **`docs/DEPLOYMENT.md`**.

## What it does
```
raw.csv (InfluxDB long) ─► bronze_signal_raw ─► silver_signal_long ─► silver_signal_wide ─► fact_process_sample
                                                       └► silver_setpoint_event               fact_layer · fact_arc_event
 data_dictionary ─► bronze_ref_signal_dictionary ─► dim_signal                                fact_setpoint_change
 Task_State ─► silver_print_run (or PostgreSQL) ─► run linkage [start,end)                    dim_run/layer/arc_state/date
                                                                  nb_04 ─► dq_result · dq_quarantine · ref_open_issue
```
Handles the dictionary's traps: logged-on-change (forward fill, time-weighted KPIs), 5 Hz-sampled pulsed current (caveated KPIs), signed-int16 `65336 → −200`, wire feed 0 in layers 1-3 (flagged, not imputed), 39 undocumented arc-state rows (quarantine register), repeated `Start` set-point re-sends, UTC ↔ local time, unconfirmed signals excluded from KPIs.

## What is tested – and what is not
| Verified (CI, real data) | **Not verifiable outside Fabric – check on first run** |
|---|---|
| Pipeline output = customer's `cleaned.csv`: 82,123 rows × 19 columns, 0 mismatches | Fabric Git sync of the generated item files (fallback: import `notebooks_ipynb/`) |
| 15 runs, 126 arc events = 126 arc starts, KPI invariants, no NaN | OneLake `abfss` access with `notebookutils` token, `notebookutils.lakehouse.get` |
| Idempotent re-run (Bronze MERGE, per-print overwrite) | `notebookutils.notebook.run` orchestration in Python notebooks |
| 19 tables created, schemas documented in `docs/DATA_MODEL.md` | `nb_05` semantic-model creation (`semantic-link-labs`), PostgreSQL ingest template |

Local run: `pip install -r requirements-dev.txt && python -m pytest -q tests`.

## Cost headline
F2 paused outside working hours ≈ US$65/month (planning figure – verify pricing); Python notebooks instead of Spark, no Warehouse/Dataflow/pipeline, Direct Lake, incremental loads. See `docs/COST_OPTIMIZATION.md`.
