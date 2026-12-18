"""End-to-end test: runs notebooks nb_00..nb_04 locally on the sample print and checks the results."""
import sys, warnings
from pathlib import Path
import polars as pl, pytest
sys.path.insert(0, str(Path(__file__).resolve().parent))
import run_local
warnings.filterwarnings("ignore")

@pytest.fixture(scope="module")
def lake(tmp_path_factory):
    d = tmp_path_factory.mktemp("lake"); run_local.run_pipeline(d); return d

def T(lake, name): return pl.read_delta(str(lake / "Tables" / name))

def test_reconciles_with_customer_cleaned_csv(lake):
    r = T(lake, "dq_result").filter(pl.col("rule_id") == "R14")
    assert r["status"][0] == "PASS", r["detail"][0]
    assert T(lake, "silver_signal_wide").height == 82_123

def test_no_failed_rules(lake):
    assert T(lake, "dq_result").filter(pl.col("status") == "FAIL").height == 0

def test_known_data_traps_are_reported(lake):
    r = {x["rule_id"]: x for x in T(lake, "dq_result").iter_rows(named=True)}
    assert r["R04"]["failed_rows"] == 39 and T(lake, "dq_quarantine").height == 39      # undocumented arc states
    assert r["R09"]["failed_rows"] > 0 and "[1, 2, 3]" in r["R09"]["detail"]            # wire feed 0 in layers 1-3
    assert r["R11"]["failed_rows"] == 14                                                 # signed int16 fixes
    sl = T(lake, "silver_signal_long")
    assert sl.filter(pl.col("was_int16_fixed"))["value"].unique().to_list() == [-200.0]

def test_run_linkage(lake):
    runs = T(lake, "dim_run")
    assert runs.height == 15 and runs["run_key"].n_unique() == 15
    assert not runs["overlaps_previous"].any()

def test_fact_layer_invariants(lake):
    fl = T(lake, "fact_layer")
    assert fl.filter(pl.col("arc_on_ratio") > 1.0000001).height == 0
    assert fl.select(pl.any_horizontal(pl.col(pl.Float64).is_nan())).sum().item() == 0, "NaN leaked into fact_layer"
    f = T(lake, "fact_process_sample")
    weld_fps = f.filter(pl.col("is_welding") & pl.col("print_run").is_not_null())["dur_s"].sum()
    assert abs(weld_fps - fl["weld_s"].sum()) < 1e-6
    assert fl["n_arc_starts"].sum() == T(lake, "fact_arc_event").filter(pl.col("print_run").is_not_null()).height

def test_setpoint_resends_removed(lake):
    sc = T(lake, "fact_setpoint_change")
    assert (sc["delta"] != 0).all()

def test_idempotent_rerun(lake):
    before = {t: T(lake, t).height for t in ("bronze_signal_raw", "silver_signal_wide", "fact_layer", "fact_process_sample", "dim_run", "dq_result")}
    run_local.run_pipeline(lake)         # same lake, second run
    after = {t: T(lake, t).height for t in before}
    assert before == after
