# %% [markdown]
# # nb_01 – Bronze ingest
# Loads the InfluxDB export (long format) into **bronze_signal_raw** *as exported* (only the timestamp and value are typed) and the
# signal dictionary into **bronze_ref_signal_dictionary**. Uses a Delta **MERGE** on (print_id, _time, _measurement, _field), so
# loading the same export twice adds nothing (idempotent).
#
# Optional: PostgreSQL tables (print_run, layers, ...). **Preferred in production:** Fabric *mirroring* of PostgreSQL (zero pipeline CU).
# The block at the bottom is a small incremental-copy fallback and is **untested template code** (needs network access to the DB).

# %% [parameters]
LAKEHOUSE_NAME = "lh_waam"
PRINT_ID = "2026-07-14_print01"
RAW_FILE = "raw.csv"
PG_ENABLED = False
PG_HOST = ""; PG_DB = ""; PG_USER = ""
PG_PASSWORD_SECRET = ("https://<your-vault>.vault.azure.net/", "pg-password")   # (vault url, secret name)
PG_TABLES = {"print_run": "updated_at"}     # table -> watermark column

# %%
@@PRELUDE@@

# %%
src = landing_to_local(RAW_FILE)
raw = pl.read_csv(src, schema_overrides={"_value": pl.Float64}, try_parse_dates=False)
assert raw.columns[:4] == ["_time", "_measurement", "_field", "_value"], f"unexpected header: {raw.columns}"
raw = raw.with_columns(
    pl.col("_time").str.to_datetime(time_zone="UTC", time_unit="us").alias("_time"),
    pl.lit(PRINT_ID).alias("print_id"),
    pl.lit(utcnow().replace(tzinfo=timezone.utc)).dt.cast_time_unit("us").alias("_ingest_ts"),
    pl.lit(RAW_FILE).alias("_source_file"),
    pl.lit(f"{PRINT_ID}|{utcnow():%Y%m%dT%H%M%S}").alias("_batch_id"),
)
dups = raw.height - raw.unique(["print_id", "_time", "_measurement", "_field"]).height
print(f"rows={raw.height:,}  fields={raw['_field'].n_unique()}  time {raw['_time'].min()} -> {raw['_time'].max()}  duplicate keys={dups}")
raw = raw.unique(["print_id", "_time", "_measurement", "_field"], keep="last", maintain_order=True)
upsert_table("bronze_signal_raw", raw, keys=["print_id", "_time", "_measurement", "_field"])

# %%
sd = pl.read_csv(landing_to_local("signal_dictionary.csv"), infer_schema_length=0)   # all text
sd = sd.with_columns(pl.lit(utcnow().replace(tzinfo=timezone.utc)).dt.cast_time_unit("us").alias("_ingest_ts"))
write_table("bronze_ref_signal_dictionary", sd)

# %%
if PG_ENABLED:
    # --- UNTESTED TEMPLATE: incremental copy of small PostgreSQL tables by watermark ---
    import subprocess, sys
    subprocess.run([sys.executable, "-m", "pip", "install", "-q", "psycopg[binary]"], check=True)
    import psycopg
    pwd = notebookutils.credentials.getSecret(*PG_PASSWORD_SECRET)
    with psycopg.connect(host=PG_HOST, dbname=PG_DB, user=PG_USER, password=pwd) as con:
        for tbl, wm_col in PG_TABLES.items():
            tgt = f"bronze_pg_{tbl}"
            wm = None
            if table_exists(tgt):
                wm = read_table(tgt)[wm_col].max()
            q = f"SELECT * FROM {tbl}" + (f" WHERE {wm_col} > %s" if wm else "")
            cur = con.execute(q, (wm,) if wm else None)
            cols = [d.name for d in cur.description]
            df = pl.DataFrame(cur.fetchall(), schema=cols, orient="row")
            if df.height:
                write_table(tgt, df) if wm is None else upsert_table(tgt, df, keys=[cols[0]])
else:
    print("PostgreSQL ingest disabled (PG_ENABLED=False) - print_run windows are derived from robot Task_State in Silver.")

# %%
maintain_table("bronze_signal_raw")
