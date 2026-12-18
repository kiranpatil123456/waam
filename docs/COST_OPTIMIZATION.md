# Cost optimisation (Microsoft Fabric)

> Prices change – **verify against the Azure pricing page**. Figures below are planning assumptions, not quotes.

| # | Measure | Why it saves money | Where in this repo |
|---|---|---|---|
| 1 | Start on **trial / F2**; scale to F4 only if the *Capacity Metrics* app shows sustained throttling | The workload is MBs of data | – |
| 2 | **Pause the capacity** outside working hours (pay-as-you-go F SKU, not a reservation, while usage is sporadic) | Paused capacity bills no compute | `scripts/capacity_pause_resume.sh` |
| 3 | **Python notebooks (Polars/delta-rs) instead of Spark** | No Spark pool start-up; 2-vCore session is enough for ~320k rows | all notebooks |
| 4 | No Warehouse, no Dataflow Gen2, no Copy-activity for row work | Each adds CU; Lakehouse SQL endpoint and notebooks cover it | design |
| 5 | **Notebook orchestration**, no pipeline | No pipeline activity runs | `nb_99_run_all` |
| 6 | **Direct Lake**, no Import refresh | No refresh CU, no duplicate storage | `nb_05` |
| 7 | Incremental loads: MERGE on keys (Bronze), per-print `predicate` overwrite (Silver/Gold) | Never reprocess other prints | `_prelude.py` |
| 8 | `OPTIMIZE` + `VACUUM` (168 h) after loads; partition only large tables (by date) – not by run | Few large files, low storage and scan cost | `maintain_table()` |
| 9 | Keep raw exports as compressed files in cheap storage with retention; **OneLake shortcut** for MinIO instead of copying | Storage only paid once | design |
| 10 | Eventhouse only in phase 2 with short hot-cache retention | Always-on CU avoided until needed | `ARCHITECTURE.md` |
| 11 | Capacity Metrics alert at 70 % sustained utilisation; one CU budget per workload | Early warning | – |
| 12 | Downsample high-frequency series in visuals (per second / per layer), use `fact_layer` for KPIs | Fewer rows scanned per visual | `POWERBI_REPORT_SPEC.md` |

## Planning estimate (verify prices)
Assumptions: F2 pay-as-you-go ≈ **US$0.36/h** (list price at time of writing), run 8 h × 22 working days = 176 h/month, OneLake storage < 1 GB (≈ US$0.02/GB-month), Power BI viewers covered by capacity or Pro licences already owned.

| Scenario | Compute | Storage | ≈ Monthly |
|---|---|---|---|
| Phase 1, F2 paused outside hours | 176 h × 0.36 ≈ **$63** | ~$0.02 | **≈ $65** |
| Phase 1, F2 24×7 (for comparison) | 730 h × 0.36 ≈ $263 | ~$0.02 | ≈ $263 |
| Phase 2 live path | F4–F8 during prints + Eventhouse; size after a 2-week pilot | – | to be estimated from Capacity Metrics |
