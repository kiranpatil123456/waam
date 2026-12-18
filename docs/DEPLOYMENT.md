# Deployment guide – from GitHub repo to a running Fabric workspace

**Goal:** connect an empty Fabric workspace to this repo → everything (Lakehouse + 7 notebooks) is created automatically → run one notebook → Bronze/Silver/Gold tables, DQ results and a Direct Lake model exist.

> **Honest status.** The notebook *logic* is tested: CI runs the exact shipped notebook code against the sample print and reconciles it with the customer's `cleaned.csv` (82,123 rows, 19 columns, 0 mismatches). The Fabric-specific plumbing (Git item format, OneLake paths, `notebookutils`, `semantic-link-labs`) could **not** be executed from the environment this repo was built in. Each such point is marked **VERIFY** below with a fallback; expect to spend ~30 minutes on the first run.

## 0. Prerequisites
| Need | Detail |
|---|---|
| Fabric capacity | Trial, or **F2** (cheapest paid SKU). Workspace must be assigned to it. |
| Tenant settings (admin) | "Users can create Fabric items", "Users can synchronize workspace items with their Git repositories" and the GitHub variant must be enabled. |
| GitHub | This repo pushed to your GitHub (private is fine). A personal access token (fine-grained: *Contents: read/write* on that repo) or the GitHub app connection. |
| Permissions | Workspace **Admin** or Member with Git permissions. |

## 1. Push the repo
```bash
unzip waam-fabric.zip && cd waam-fabric
git init -b main && git add . && git commit -m "WAAM Fabric accelerator"
git remote add origin https://github.com/<org>/waam-fabric.git && git push -u origin main
```
The sample data is ~30 MB (below GitHub's 100 MB file limit) – no Git LFS needed.

## 2. Create the workspace and connect Git
1. Fabric → **Workspaces → New workspace** → name `WAAM-dev` → License mode: your trial/F2 capacity.
2. **Workspace settings → Git integration → GitHub** → add your account/token → Repository `<org>/waam-fabric`, Branch `main`, **Git folder `/fabric`** (important – only this folder holds Fabric items) → **Connect and sync**.
3. Choose *Sync Git content into workspace* (workspace is empty, Git wins).

**Result:** `lh_waam` (Lakehouse) and `nb_00` … `nb_05`, `nb_99` (notebooks) appear.
**VERIFY:** open one notebook. If the Git sync reports a format error for a notebook, import the fallback instead: *Workspace → Import → Notebook* and pick the files in `notebooks_ipynb/` (identical code).

## 3. Load the sample data into the Lakehouse (Git does not sync data)
Choose one:
- **A – automatic:** open `nb_00_bootstrap_sample_data`, set `GITHUB_RAW_BASE = "https://raw.githubusercontent.com/<org>/waam-fabric/main"` (private repo: also `GITHUB_TOKEN`, read from Key Vault – never commit it), **Run all**. Requires outbound internet from the notebook session (**VERIFY**: if your tenant blocks it, use B).
- **B – manual:** Lakehouse `lh_waam` → Files → create folder `landing` → upload `data/sample/raw.csv`, `cleaned.csv`, `data_dictionary.xlsx` and `reference/signal_dictionary.csv`.

## 4. Run the pipeline
Open **`nb_99_run_all`** → *Run all* (a few minutes including session start-up). It runs nb_01 Bronze → nb_02 Silver → nb_03 Gold → nb_04 Data quality → nb_05 semantic model.
Notebooks do **not** need a default Lakehouse attached: they find `lh_waam` by name in the current workspace (`LAKEHOUSE_NAME` parameter).

Expected result (sample print): Bronze 321,410 rows; `silver_signal_wide` 82,123 rows; 15 `dim_run` rows; `dq_result` rule **R14 = PASS** (reconciliation with `cleaned.csv`); R04 = WARN with 39 quarantined rows (undocumented arc codes); R09 = WARN (wire feed 0 in layers 1–3).

## 5. Verify
In the Lakehouse **SQL analytics endpoint**:
```sql
SELECT rule_id, status, failed_rows FROM dq_result ORDER BY rule_id;
SELECT print_run, layer, weld_s, arc_on_ratio, heat_input_kJ_per_mm_approx FROM fact_layer ORDER BY print_run, layer;
```
If tables do not show up in the Lakehouse explorer, press **Refresh** on *Tables* (tables created by path are discovered by the metadata sync; can take a minute) – **VERIFY**.

## 6. Semantic model and report
- `nb_05` creates **WAAM_Semantic_Model** (Direct Lake) with relationships and DAX measures through `semantic-link-labs` (**VERIFY**: API names change between releases).
- **Manual fallback (5 min):** Lakehouse → *New semantic model* → select all `fact_*`, `dim_*`, `dq_*` tables → open the model → add the relationships listed in `docs/DATA_MODEL.md` and the measures in `docs/KPI_DEFINITIONS.md`.
- Build the report with `docs/POWERBI_REPORT_SPEC.md` (5 pages). A `.pbix`/PBIR report is deliberately **not** shipped: report files hard-code workspace/model IDs and would break on sync.

## 7. Schedule and cost control
- Schedule `nb_99_run_all` (Notebook → *Schedule*), e.g. daily after the print – or run on demand.
- Pause the capacity outside working hours: `scripts/capacity_pause_resume.sh` (see `docs/COST_OPTIMIZATION.md`).

## 8. Promote dev → prod
Create workspace `WAAM-prod`, connect it to branch `main` (dev uses branch `dev`), or use Fabric **deployment pipelines**. Because notebooks resolve the Lakehouse by name, no ID re-mapping is needed. Re-run `nb_99` in prod (data is per-environment).

## Troubleshooting
| Symptom | Cause / fix |
|---|---|
| `RuntimeError: Files missing in Files/landing` | nb_00 not run / files not uploaded (step 3). |
| `KeyError`/error in `notebookutils.lakehouse.get` | `LAKEHOUSE_NAME` ≠ the Lakehouse display name, or notebook runs in a different workspace. |
| 403 / auth error writing Delta | The user running the notebook needs Contributor+ on the workspace. Token is fetched per call via `notebookutils.credentials.getToken("storage")`. |
| `deltalake ... too old` | Run `%pip install -U deltalake polars` as the first cell, or create a Fabric *Environment* with these libraries and attach it. |
| `notebookutils.notebook.run` fails in nb_99 | Run nb_01 → nb_04 manually in order (each is independent and idempotent). |
| nb_05 fails | Optional; use the manual semantic-model fallback (step 6). |
| DQ rule `FAIL` stops the run | Intended. Read `dq_result.detail`; set `FAIL_ON_ERROR=False` in nb_04 only to inspect. |
