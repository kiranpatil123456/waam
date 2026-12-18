# Data quality & governance

## Rules (`nb_04_data_quality` → `dq_result`, catalogue in `ref_dq_rule`)
| ID | Rule | Severity | Action | Sample-print result |
|---|---|---|---|---|
| R01 | `time_utc` strictly increasing | fail | stop pipeline | PASS |
| R02 | no nulls in the 15 core signals | fail | stop | PASS |
| R03 | `task_state` ∈ {1,2,3} | fail | stop | PASS |
| R04 | `arc_state_code` is a known code | warn | flag + `dq_quarantine` | **39 rows, 8 unknown codes** |
| R05 | welding ⇒ current > 0 | warn | flag | 3 rows |
| R06 / R07 | voltage 0–60 V / current 0–500 A | warn | flag | PASS |
| R08 | layer non-decreasing within a run | warn | flag | 2 rows |
| R09 | `wire_feed_set_rpm` = 0 while welding (layers 1–3, under review) | warn | flag, **no imputation** | 2,505 rows, layers 1–3 |
| R10 | run windows do not overlap | fail | stop | PASS |
| R11 | signed-int16 values corrected (65336 → −200) | info | corrected | 14 values |
| R12 | dashboard events repeating an unchanged value (Start re-send) | info | excluded from `fact_setpoint_change` | 419 events |
| R13 | unconfirmed signals excluded from KPIs | info | see `ref_open_issue` | 3 |
| R14 | **reconciliation with the customer's `cleaned.csv`** (rows + 19 columns) | fail | stop | PASS – 0 mismatches |

"Quarantine" = register + flag, **not delete**: removing a state row would corrupt the `dur_s` of its neighbours.
Open questions for the customer are in table `ref_open_issue` (OI-01 … OI-08).

## Governance checklist
- **Lineage:** Fabric lineage view (Lakehouse → notebooks → semantic model → report); `_batch_id`, `_source_file`, `_ingest_ts` on Bronze.
- **Naming:** `bronze_*`, `silver_*`, `fact_*`, `dim_*`, `dq_*`, `ref_*`; notebooks `nb_NN_*`; Lakehouse `lh_waam`; model `WAAM_Semantic_Model`.
- **Security:** workspace roles (Admin/Member = engineering, Viewer = analysts); share the semantic model/report, not the workspace; apply a sensitivity label to the workspace if the customer data is confidential; secrets (PostgreSQL password, GitHub token) only from **Azure Key Vault** (`notebookutils.credentials.getSecret`).
- **Change control:** all items in Git; PRs to `main`; CI (`.github/workflows/ci.yml`) re-runs the notebook code on the sample print and fails on any reconciliation mismatch.
