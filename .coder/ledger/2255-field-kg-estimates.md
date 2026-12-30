# Prior-Art Ledger — GH #2255 (Field Kilogram Estimates: Niger / Mali vs Ethiopia)

> Per-task ledger. Inherits the repo §0 baseline in `.coder/ledger/STANDING.md`.

**Search tier used:** ripgrep + git (floor). Direct inspection of `CONTENTS.org`,
wave scripts, `transformations.py`, `data_info.yml`, held Stata `.dta` headers,
and held questionnaire PDFs in the node-local L1 cache.

## §1 Task, restated
Measure and compare the cross-country instrument wording, row/mass coverage,
`u == 'Kg'` & container consistency, and `harvest_kg` / `yield_kg` counterfactual
impact of field kilogram estimates on `crop_production` across:
- **Niger** (`2011-12` rainy `as02eq07c` + dry `as03eq09c * as03eq06`, `2014-15`
  `AS02EQ07C`, `2018-19` derived `tia-grain-nsu` on `Tiya`/`Grain`, `2021-22`
  `s16cq16c` keyed `survey-kg-estimate`);
- **Mali** (`2014-15` absent, `2017-18` `KgFactor` via `s7fq13d` not `Quantity_kg`,
  `2018-19` absent, `2021-22` `s16cq16c` keyed `survey-kg-estimate`);
- **Ethiopia** (`2011-12` absent — §9 records kg directly; `2013-14`–`2021-22`
  `Quantity_kg_estimate` from `ph_s9q05` / `s9q06`, unconsumed by `harvest_kg`,
  beside optional `shipped_factors=ethiopia.crop_conversion_factors()`).

No served `crop_production`, `harvest_kg`, or `transformations.py` code is mutated
(`0` cache hashes moved across Niger, Mali, and Ethiopia). Deliver a read-only
audit module (`lsms_library/_field_kg_estimate_audit.py`), synthetic + held-data
tests (`tests/test_gh2255_field_kg_estimates.py`), proposed `CONTENTS.org` prose
in evidence (`contents_addition.org`), and a decision-ready Tier-C report.

## §2 Existing machinery (this task's area)

| symbol | path:line | what it does | tested? | reuse / extend / new |
|--------|-----------|--------------|---------|----------------------|
| `harvest_kg_factors` / `harvest_kg` / `yield_kg` | `lsms_library/transformations.py:7337,8055,8466` | Computes crop kilogram ladder (`survey_kg`, `reported`, `shipped`, `survey_median`, `metric`, `inferred`, opt-in `price_implied`, `none`), plot-crop `Harvest_kg`, and `Yield_kg` | `tests/test_niger_crop_survey_kg.py`, `tests/test_mali_crop_survey_kg.py`, `tests/test_crop_kg_factor.py` | reuse |
| `KG_FACTOR_LAYERS` | `lsms_library/transformations.py:6445` | Canonical tuple of harvest kg factor rungs | yes | reuse |
| `get_data_file` | `lsms_library/data_access.py` | Resolves held `.dta` paths through L1 DVC cache without invoking DVC CLI | yes | reuse |
| `Country._table_cache_hash` / `Wave._input_hash` | `lsms_library/country.py` (per `STANDING.md §2`) | Content-hash cache gates | yes | reuse |
| `ethiopia.kg_estimate_receipt` / `crop_conversion_factors` | `lsms_library/countries/Ethiopia/_/ethiopia.py:3972` | Compares Ethiopia `Quantity_kg_estimate` to applied `harvest_kg` factors / official WB `Crop_CF` | `tests/test_gh2124_ethiopia_kg_estimate.py` | reuse |
| `lsms_library/_field_kg_estimate_audit.py` | new | Read-only cross-country measurement, verbatim Stata label extraction, `u == 'Kg'` / container consistency diagnostics, and non-mutating counterfactual `Quantity_kg` <-> `Quantity_kg_estimate` evaluator | `tests/test_gh2255_field_kg_estimates.py` | new (unimported by builders) |

## §3 Definitions & conventions in force
- **`crop_production.Quantity_kg`**: per `lsms_library/data_info.yml:3075-3142`. Optional canonical float column read first by `harvest_kg` on the `survey_kg` rung (GH #1436, ruling `@ligon` 2026-11-04). A 0 beside positive `Quantity` is NA; don't-know sentinels are masked; off-label totals (<0.1x or >10x nominal) are named (`kg_survey_off_label`) and still served (ruling 2026-11-05).
- **`crop_production.Quantity_kg_estimate` / `Quantity_kg_estimate_source`**: per `lsms_library/data_info.yml:3143-3159` and `Ethiopia/_/CONTENTS.org:7620-7690` (GH #2124, ruling 2026-12-21). Field team's kilogram estimate served as recorded (including 0); **never** read by any `harvest_kg` rung.
- **Ethiopia W2 Kurbet vs Quintal**: per `Ethiopia/_/CONTENTS.org:7693-7712` (GH #2254). Three W2 `KURBET` lines are kept distinct from `Quintal` (W2 Quintal pairs: 5,064 with 272 > 2x apart; across W2-W5: 13,969 pairs, 642 > 2x).
- **Niger 2011-12 / 2014-15 / 2018-19 / 2021-22 `Quantity_kg`**: per `Niger/_/CONTENTS.org:3246-3290, 3923-4045` and `tests/test_niger_crop_survey_kg.py`. 2011-12 (`as02eq07c` rainy + `as03eq09c * as03eq06` dry 3E), 2014-15 (`AS02EQ07C`), 2018-19 (no instrument kg column; 2,549 `Tia`/`Grain` rows populated via `tia-grain-nsu`, GH #1555), 2021-22 (`s16cq16c`, keyed `survey-kg-estimate`, 11,941 rows after GH #2161 `999` missing-code decode).
- **Mali 2014-15 / 2017-18 / 2018-19 / 2021-22**: per `Mali/_/CONTENTS.org:4415-4465, 6318-6475`. 2014-15 `s3aq08c` unwired (mixes factors and totals); 2017-18 `s7fq13d` wired as per-unit `KgFactor` (GH #1749), not `Quantity_kg`; 2018-19 no kg column (`s16cq16c` is sold state); 2021-22 `s16cq16c` on 306 rows (285 unfinished `harvest-to-date`), keyed `survey-kg-estimate`.

## §4 Invariants & assumptions
- Repo-wide invariants per `STANDING.md §4` (sanctioned IO only; no DVC CLI; pandas 3.0 safe; no in-tree `.parquet` writes).
- **Zero cache-hash movement**: `_field_kg_estimate_audit.py` MUST NOT be imported by `lsms_library/__init__.py`, `country.py`, `transformations.py`, or any wave builder under `lsms_library/countries/`.
- **Non-mutating counterfactuals**: `counterfactual_move_to_estimate` copies `crop_production` and explicitly preserves `cp.attrs` (`unit_kg`, `country`) so `harvest_kg_factors` sees declared unit weights (e.g. `quintal: 100.0`) identically to production calls.
- **Conflict avoidance**: Do NOT edit `Niger/_/CONTENTS.org` or `Mali/_/CONTENTS.org` in git (open PR #2692); deliver proposed `CONTENTS.org` additions in `$SUCODER_DISPATCH_EVIDENCE_DIR/contents_addition.org`.

## §5 Reuse decision

| quantity | decision | reason |
|----------|----------|--------|
| `harvest_kg_factors` / `harvest_kg` / `yield_kg` | reuse | Exact production ladder and reduction (`§2`) |
| `get_data_file` + `StataReader` | reuse | Sanctioned lock-free L1 `.dta` header read (`STANDING.md §4`) |
| `Country._table_cache_hash` / `Wave._input_hash` | reuse | Canonical cache-invalidation proof (`STANDING.md §2`) |
| `ethiopia.kg_estimate_receipt` / `crop_conversion_factors` | reuse | Existing GH #2124 / #852 comparison machinery (`§2`) |
| Cross-country `#2255` audit & counterfactual helpers | new (`_field_kg_estimate_audit.py`) | No existing helper runs non-mutating `Quantity_kg -> Quantity_kg_estimate` rung-fallthrough counterfactuals or aggregates `u == 'Kg'` + container-consistency statistics across Niger, Mali, and Ethiopia |

## §6 Open questions for the human
- **Tier-C decision on GH #2255**: Keep Niger (`2011-12`, `2014-15`, `2021-22`) as `Quantity_kg` (moving Niger drops 76%–87% of `harvest_kg` rows and 72%–78% of `yield_kg` plots with no conversion table fallback), keep Ethiopia W2–W5 as `Quantity_kg_estimate` (GH #2124 settled; official `Crop_CF` exists), and decide whether **Mali `2021-22`** (`s16cq16c`: 306 rows, 285 unfinished `harvest-to-date`, 49%–52% of sacks >2x off nominal, moving costs only -70 plot-crop rows / -1.20% kg / -61 `yield_kg` plots) should (a) stay `Quantity_kg` with `survey-kg-estimate` for EHCVM-2 uniformity with Niger `2021-22`, or (b) move to `Quantity_kg_estimate`.

---
### Phase 3 — verification
- `lsms_library/_field_kg_estimate_audit.py:extract_stata_kg_labels` — OK (anchored on §2/§4): reads `.dta` headers via sanctioned `get_data_file`, no DVC CLI.
- `lsms_library/_field_kg_estimate_audit.py:wave_harvest_kg_summary` — OK (anchored on §2/§3): delegates all kg resolution to `transformations.harvest_kg_factors`, `harvest_kg`, and `yield_kg`.
- `lsms_library/_field_kg_estimate_audit.py:instrument_agreement_summary` — OK (anchored on §3): reproduces Ethiopia #2124/#2254 counts (5,064 Quintal / 272 >2x in W2) and Niger/Mali #1436 figures directly from served frames.
- `lsms_library/_field_kg_estimate_audit.py:counterfactual_move_to_estimate` — OK (anchored on §2/§4): deep-copies input, preserves `attrs['unit_kg']` and `attrs['country']`, invokes production `harvest_kg_factors`/`harvest_kg`/`yield_kg`.
- `lsms_library/_field_kg_estimate_audit.py:verify_zero_cache_hash_movement` — OK (anchored on §2/§4): verifies 0 cache-hash movement across Niger, Mali, and Ethiopia against `PINNED_CROP_PRODUCTION_HASHES`.
