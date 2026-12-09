# #1742 ordinary Ethiopia ESS3 roster dtype

## §1 Task

On private preferred 45-patch head `83b95370a09cbd2c51a4fc067ca83b7c6354b55c`, preserve the dtype of the proved stock singleton 2015–16 ordinary `household_roster` result when it is served by narrowing a genuinely wider ordinary concatenation. The measured residual is only `MonthsAway`, signed NumPy int32 in the one-leaf build, widened to NumPy float64 when a positive ESS4 leaf supplies `WeeksAway` but not `MonthsAway`. Existing membership and sample join already agree. Evidence `isa-1742-stock-dtype.v6FIWqrj` (seal `e9c67ca55bc7b0fc3f081d728904447c4841c939e73e3f536d8ae04c9774cc11`), design `isa-1742-stock-dtype-design.Q66thJED` (seal `4a321443c558247e0eba4a0cbc2f8e2b3c25d2f2ef8e58eda50047a99e54326e`). Neither is native data or a general dtype contract.

## §2 Existing machinery and tests

Search tier local Git and ripgrep. Earliest ESS surveys use months away, modern ESS surveys use weeks away. See Ethiopia `_/CONTENTS.org:4913–4944` and `2015-16/_/data_info.yml` vs `2018-19/_/data_info.yml:63–76`. Both are household forms, not combined PP/PH visits. The FCT TODO is unrelated. No conflicting LOGBOOK/WAITING entry was found. No survey declarations changed in the preferred base relative to the audited Ethiopia roster paths.

| Reuse | Anchor and existing check |
| --- | --- |
| Actual stock logical Wave result and generation | `country.py` `Wave.grab_data`, `_read_l2_wave_cache`, `_stock_no_cache_yaml_getter`; `.coder/ledger/1742-yaml-wave-emission-reuse.md`; use same-open/invocation `DirectYAMLSchemaOrigin`, never plain parquet. |
| Observe the exact normalized per-visit frame before concat | `Country._aggregate_wave_data` `normalize_wave_frame`, the `capture(wave_result, w)` site and single vs multiple `pd.concat`; `tests/test_gh1742_ordered_column_receipt.py:72–99` proves a non-stock dtype contrast even with the names receipt. |
| Keep same-open admission and ordinary-only routing | `Country._inspect_l2_country_cache` `lsms_make_inputs`, drops, expected hash, explicit coverage, strict Nigeria date and ordinary branches; `_select_ordinary_wave_columns`, `_ordinary_schema_absence_scope` current/uncached stage veto; `tests/test_gh1742_ordered_column_receipt.py`, other scoped producer suites. |
| Publish only a real current ordinary emission | `finish_ordinary_waves`, `ordinary_publication_hash`, `_country_publication.publish`, `local_tools.to_parquet` and `stamp_parquet_hash`; `.coder/ledger/1742-producer-backed-subset-option.md`. Re-stamping is not fresh evidence. |
| Real generated roster and Sample routes | `tests/test_gh1288_ethiopia_nested_age_source.py:33–76` and sealed three-fresh-process actor. Normal finalizer keeps Current Sample `v`, canonical kinship, ordering and values. |

## §3 Definitions

Inherit `STANDING.md` §3, `CLAUDE.md` “MonthsSpent / MonthsAway / WeeksAway”, and canonical `lsms_library/data_info.yml`. Neither the Ethiopia roster declaration nor global roster finalizer forces a dtype for these residence columns. The measured singleton is the public Country call, not a Wave-only return and not `household_characteristics`. Retain existing positive names v1, typed-empty and absence contracts verbatim.

## §4 Invariants

Only a genuine named logical ESS3 Wave under its stock direct YAML and physical path, unchanged opening generation, absence of active or uncertain materialization owner, and exact successful pre-concat dtype may authorize this pilot. Country cache evidence must be same open as rows and agree with generation and membership. NumPy signed int32 to NumPy float64 is injective over the entire int32 domain. Decline the cast for nonfinite, missing, fractional or out-of-range values, sign changes on round-trip, mismatched dtype/owner/coverage, or unavailable facts. A pass on values alone is not proof. Preserve wider live file, its generation and coverage, all scientific data, and every other consumer. No native data, network, provider, protected jobs, assumed-fresh or explicit/strict Make behavior changes. No deliberate refresh to retroactively make proof.

## §5 Decisions

Reuse ordinary v1 membership and exact producer/generation admission. Extend only with separate versioned one-field facts at Wave and Country tiers. The Wave writer records actual fresh owned int32 and Wave reuse checks that fact with actual int32 in the same opened payload. The Country writer records its actual normalized ESS3 before concat, checks both generations and the fully positive ordinary pool, and never promotes a names-only Wave. Do not reinterpret v1 names, typed-empty, current opaque cache or a receipt from another scope. Add one fixed typed projection on a private result. Leave old and uncertain cases compatible, with no additional work on read. If a legitimate fingerprinted write changes keys, measure/report it independently of the ready product, not via a registry exclusion or read-gate build work.

## §6 Open questions

No generic dtype or fallback rebuild policy is selected. Actual generated same-root ESS3 cold -> ESS3+ESS4 with ESS3 source withheld -> raw-free warm ESS3 has exact singleton typed equality and no wider rewrite on the private pilot. Typed reconstruction is unqualified for other fields, waves, backends and native inputs. The final private runtime has a real shared fingerprint change. Root measured all 45 fingerprints, 559 Country and 1,457 declared Wave keys changed on its first runtime; no materialization cost was measured. Keep the pilot outside the ready train pending independent review of the exact final transition. This task authorizes private evidence and no hosted action.
