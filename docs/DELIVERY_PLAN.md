# Delivery plan

| Phase | Scope | Exit criteria |
|---|---|---|
| 0 Prototype (this repo) | Sample print → Bronze/Silver/Gold, DQ, KPIs, model | `nb_99` runs green in a Fabric workspace; R14 = PASS |
| 1 Batch pipeline + report | PostgreSQL (mirroring or copy), MinIO shortcut, scheduled InfluxDB export, report pages 1-5, dev→prod | Two further prints processed without code change; customer signs off KPI definitions |
| 2 Live + camera | Eventstream → Eventhouse, camera frames, `feat_layer` for ML | Latency target agreed; labelled layers available |

**RACI (suggested):** Data engineer – R (pipeline, DQ); Customer process engineer – A for KPI definitions and open issues; BI developer – R (model/report); IT admin – C (capacity, tenant settings, Key Vault); Research lead – I.

## Top risks
| # | Risk | Mitigation |
|---|---|---|
| 1 | Unconfirmed signal meanings (OI-01/02/04) | Excluded from KPIs; `ref_open_issue`; customer workshop |
| 2 | Current sampling limits KPI accuracy | Caveat on every KPI; ask if 25 Hz capture is possible |
| 3 | PostgreSQL schema unknown / mirroring unsupported | Watermark copy template in nb_01; run windows derivable from signals |
| 4 | Fabric item-format drift | `.ipynb` fallbacks; CI regenerates items |
| 5 | Capacity cost creep | Pause schedule, Metrics alert at 70 % |
| 6 | Wire-feed = 0 in layers 1–3 misleads analysis | R09 flag, never imputed |
| 7 | Time zone / DST | UTC stored; `LOCAL_TZ` parameter |
| 8 | Multiple prints: `print_run` restarts at 1 | `run_key = print_id\|Rnn` everywhere |

## Questions to ask the customer
1. Meaning of `AVC_Lorch_r`, `Extraccion`, `Habilitar_Robot`? 2. Labels for the 8 undocumented `arc_state_code` values and for 8800/8804/9060/8292/8288? 3. Why is wire feed logged as 0 in layers 1–3? 4. Can the PLC log the pulsed current at ≥ 25 Hz? 5. PostgreSQL flavour, access method and the `print_run`/layer/test-result schema? 6. How will further prints be exported from InfluxDB (schedule, retention, API access)? 7. Quality outcome per layer/part for later ML? 8. Latency target and who consumes the dashboards (number of viewers → licensing)?
