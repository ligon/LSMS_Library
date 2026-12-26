# Prior-Art Ledger — issue 2147 / purchase-gap-valuation

> Per-task ledger (from `TEMPLATE.md`). Inherits `STANDING.md` §0–§4 (anchors
> at `b23b42ac`). Cites `CLAUDE.md` and `lsms_library/data_info.yml` rather
> than copying them. **This is a DESIGN ledger.** No library code, tests or
> docs changed in this lane. Anchors are `path:line` at `c7ea2da23`, the
> worktree base (GitHub `development`).

**Search tier used:** ripgrep+git floor. The `gitnexus` MCP server did not
connect (`CONNECTION_CLOSED`), so no `gitnexus_impact` / `detect_changes` was
run. I used the substitutes named in `CLAUDE.md` § "Code intelligence":
`rg` call-site sweeps, plus a closure probe of the build fingerprints (§5.2).

**Evidence tags.** Each number in this ledger carries one tag:
- **[probe]**: measured in this lane at `c7ea2da23`. The import identity was asserted, and no survey data was read.
- **[research]**: the bills-with-gaps research run of 2026-12-16 at `c7ea2da23`, outside the API. Durable copy: `/global/scratch/users/ligon/tmp/bills-with-gaps-replay.zip` (`weekly_prices.py`, `check_ehcvm.py`, `comparison.csv`). The issue calls it evidence, not a spec.
- **[ledger:N]**: a prior ledger in `.coder/ledger/`.
- **[issue:N]**: the body of GitHub issue N.
- **[arith]**: arithmetic across two such sources. It is not a measurement.

## §1 Task, restated

`food_expenditures` is runtime-derived from `food_acquired` (`Country._FOOD_DERIVED`; never cached, never in `data_scheme.yml`). It gains an **opt-in rung** that fills a *purchase gap*. A purchase gap is a `food_acquired` row with `s == 'purchased'`, a positive finite `Quantity`, and a blank or zero `Expenditure` (`docs/guide/country.md:252-254`). The rung values the row as `Quantity × a median unit price`, taken from other households' reported purchases of the same food (`j`) in the same native unit (`u`, which carries the package size in EHCVM, GH #1224) within the same wave (`t`), at the finest geography with enough support.

The ruling is in the issue 2147 body and the handoff (`aeb405f7a`, 2026-12-17). It says:
- build it now, never as the default;
- register it as a derivation;
- donors exclude amounts already estimated from other households (#2084, #2016);
- measure the cache cost cold before landing.

The existing `valuation=` rungs (`own_price`, `median_price`) value non-purchased rows only and stay as they are. Niger's "Only previously valued" ruling (`Niger/2018-19/_/mapping.py:416-420`) governs the **default** build and stays as it is. The opt-in rung may value the rows it leaves NA (ruled 2026-12-17, §6 R6(ii)). The motivating corpus is the six EHCVM rounds of Burkina Faso, Mali and Niger (2018-19, 2021-22). There, 31,532 household-rounds with a payment have a gap [ledger:1985-purchase-coverage]. This phase delivers the design and the questions that need a ruling.

## §2 Existing machinery (this task's area)

| symbol | path:line | what it does | tested? | reuse / extend / new |
|---|---|---|---|---|
| `VALUATION_RUNGS`, `VALUATION_SOURCES`, `VALUATION_GEO_LEVELS` | `lsms_library/transformations.py:3465`, `:3468`, `:3474` | rung names; the per-row source partition; the coarse geo rungs (`v`, `District`, `Region`) | yes (`tests/test_own_production_valuation.py`) | **extend**: add one source value (§5.1) |
| `_normalize_valuation_arg` | `transformations.py:3477` | validates `valuation=` (str or tuple; order is precedence) | yes | **extend**: accept the new name |
| `_geo_key_tokens` | `transformations.py:3507` | null geo becomes a unique token, so it never pools | yes | **reuse**. #2038 is open: `''` is *not* nulled |
| `food_acquired_valued` | `transformations.py:3527` | sets 0 to NaN (`:3713`); candidates are `~purchased & ~reported` (`:3722`); #1984 unit rule (`:3736-3740`); pool is `paid & measurable` (`:3743`); rung loop in tuple order (`:3756-3765`); partition and attrs counts (`:3767-3783`) | yes | **extend**: second candidate class, one rung branch |
| `_own_price_rung` | `transformations.py:3787` | household's own sum(value)/sum(qty) per `(t,i,j,u)` | yes | untouched |
| `_median_price_rung` | `transformations.py:3824` | RangeIndex work frame; `(t,v)` geo join; `ValuationLadderWarning` when a rung resolves to nothing (`:3866-3902`); calls `median_price_valuation` with `item_keys=('_t','_j','_u')` (`:3914-3923`) | yes | **reuse** the geo-join block (extract a helper) |
| `median_price_valuation` | `transformations.py:9447` | the WB `valuation_median_crops` ladder. The threshold is a **count of rows** (`:9844-9847`), and the national median is an **unconditional fallback** (`:9860-9869`). It has the `_observe_cells` hook (`:9853-9857`, GH #1998) | yes (`tests/test_median_price_valuation.py`) | **reuse as Option B only** (§6 R2) |
| `food_expenditures_from_acquired` | `transformations.py:3926` | refuses rungs unless `basis == 'total'` (`:4031-4036`); calls `_observe_valuation` before replacement (`:4053-4055`); drops zero or NaN (`:4068`); keeps only purchased under `basis='purchased'` (`:4069-4072`); `groupby([t,i,j,s]).sum()` | yes | **extend**: a per-rung basis rule |
| `_unit_sentinel_mask`, `_is_currency_denominated`, `_level_or_column` | `transformations.py:4837`, `:1046`, `:3498` **and** `:4903` | the #1984 unit rule and the positional accessor. `_level_or_column` is defined **twice**; the `:4903` definition shadows `:3498` at import | yes | **reuse; DO NOT EDIT**. All three are in the framework-import fingerprint of Ethiopia, GhanaLSS and Uganda [probe] |
| `_check_table_kwargs` | `lsms_library/country.py:1052`; valuation block `:1131-1146` | the one table-gated kwarg gate (GH #1911). Today `valuation=` requires an explicit `basis='total'` (`:1140-1146`) | yes (`tests/test_gh1911_feature_gated_kwargs.py`) | **extend**: per-rung basis rule HERE |
| Feature gate | `lsms_library/feature.py:59`, `:69`, `:1316-1330` | `_TABLE_GATED_KWARGS` is the gate's signature; Feature calls the gate up front and forwards its return | yes | **no change**. Feature inherits the rule |
| `Country._valuation_geo` | `country.py:4597` | returns `cluster_features[District, Region]` for present columns; warns on a degraded ladder | yes (`TestDegradedLadder`) | **extend**: also offer `Rural` (§5.1) |
| generated-method wiring | `country.py:11365-11371` (observe, `valuation`, `geo`); `:11430`, `:11447` (re-raise when `valuation is not None`); `:11508-11518` (re-attach `valuation*` attrs); `:11551` (`_attach_coverage`) | read-time plumbing | yes | **reuse** |
| `_purchase_counts` | `lsms_library/_food_expenditure_coverage.py:263` | `food_purchase_coverage` counts the **input** frame only: gaps, `households_with_payment_and_gap` (`:338`), `gap_derivations` (`:341`) | yes (`tests/test_food_expenditure_coverage.py`) | **extend**: add after-valuation fields; leave the input fields unchanged |
| `_count_coverage` | `_food_expenditure_coverage.py:354` | non-purchase roles; `imputed` is `ValuationSource.isin(VALUATION_RUNGS)` (`:386-387`) | yes | **unchanged** if the new name stays out of `VALUATION_RUNGS` (§5.1) |
| `valuation_support`, `_Support`, `purchase_influence` | `lsms_library/food_audit.py:255`, `:143`, `:353` | #1998 donor-support audit; #2002 purchase screen | yes | **reuse** in validation (V3). Extending them to the new rung is out of scope |
| `derive_ehcvm_purchase_value`, `_unit_key`, `unit_match` | `lsms_library/ehcvm.py:598`, `:338`, `:579` | #876: served purchased `Expenditure = Quantity × s07bq08/s07bq07a` only when unit code AND size match, else NA | yes | **reuse** (donor legitimacy, §4.10). Do not edit: it is in the EHCVM waves' framework-import fingerprint |
| `food_acquired_ehcvm`, `inputs_last_purchase`, `DERIVATION_NAME` | `ehcvm.py:644`, `:752`, `:285` | stamps `…::7day-purchase-at-last-purchase-unit-value` on **every** purchased row, the NA ones included; the last-purchase columns are dropped from the served frame and recoverable only through `derivation_inputs` | yes | **reuse** (Option D2/D3 only, §6 R1) |
| Niger #1708 local median | `countries/Niger/2018-19/_/mapping.py:526` (`local_median_unit_values`), `:429`/`:437` (floors), `:416-420` (ruling text) | at least 3 genuine reports in the cluster, else at least 3 in the region, else NA, **no national fallback**, with held-out evidence in the comments (`:422-436`) | yes | **precedent** for the floor and for having no fallback (§6 R2) |
| derivations registry | `lsms_library/derivations.py:615` (`summary_for_frame`), `:639` (`attach`), `:131` (`MULTI_SEP`), `:137` (`BASES`), `:147` (`REQUIRED_FIELDS`), `:728` (`call_inputs`); `Country.derivation_inputs` `country.py:4215` | the record, the attrs summary, and the raw inputs | yes (`tests/test_derivations.py`) | **reuse**. Do NOT edit `parse_key`, `union_keys` or `MULTI_SEP`: they are in fingerprints [probe] |
| framework-entry precedent | `lsms_library/derivations.yml` (`::interview_date::date-day-imputed`); its process-ledger `inputs`: `lsms_library/datetime_parse.py:625` (`partial_date_inputs`) | an empty-country-slot key for a construction applied to every country | yes | **follow** (§5.1, R9) |
| harness mirrors | `tests/test_gh1906_feature_audit_harness.py:724-756` (`_gate_refusal`: `basis != 'total' or val not in VALUATION_RUNGS`); `bench/feature_audit/scan.py:161-164` (`KWARG_GRID`) | a second statement of the gate | yes | **update together with the gate** |
| research ladder | `weekly_prices.py` (`RUNGS`, `ladder()`, `requests()`, `counts()`) [research] | rungs `[v]`, `[region, residence]`, `[region]`, `[]`; `size >= 3` per `(period, j, u)+area`; no fallback; 5-fold household holdout, seed 20261217 | n/a | **evidence**. Its keys differ from the API's (§4.12) |

## §3 Definitions & conventions in force

- **Gap**: "A gap is a positive quantity paired with a blank or zero payment" (`docs/guide/country.md:252-254`). In the purchase coverage, "A gap requires a positive finite quantity …" (`docs/guide/data-methods.md:421`). The total-basis sentence "remains so after any requested valuation" (`data-methods.md:445`) concerns **non-purchase** roles only, so the new rung does not contradict it. The purchase report says "This report changes no payments" (`data-methods.md:436`), so after-valuation numbers must be **new** fields.
- **`reported` / `none` / candidate**: the `food_acquired_valued` docstring and `:3719-3722`. A purchased row with no outlay is "deliberately not a candidate"; that sentence changes only for the new rung.
- **Unit identifiability (#1984)**: one rule for every rung (`transformations.py:3731-3740`; [ledger:1984-food-valuation]).
- **Derivation fit rule, exemptions, "two carriers never both fire on one row"**: `CLAUDE.md` § "Derived Values" (`CLAUDE.md:828`). Required fields and `basis` vocabulary: `derivations.py:137-147`. "A derived value is a FIRST-CLASS value"; "Fabricated vs. derived is the distinction": `CLAUDE.md` § "Derived Values".
- **attrs survive only when every input agrees**: `CLAUDE.md` § "Panel ID Transitive Chains and the `attrs` Flag" (`CLAUDE.md:928`). Multi-country `Feature` drops `valuation_sources` [ledger:585-own-production-valuation].
- **A failure must not read as absence**: `CLAUDE.md:798`. The derived path re-raises when `valuation is not None` (`country.py:11430`, `:11447`).
- **EHCVM `v: grappe`; each grappe is visited in exactly one `vague`**: `CLAUDE.md` § "Gotchas with Teeth". `food_acquired` wires `visit: vague` and then drops it (`ehcvm.food_acquired_ehcvm`, `drop_columns=("visit",)`).
- **#876 served purchase**: `Quantity = (s07bq03a − s07bq04 − s07bq05).clip(0)` in the consumption unit and size. `Expenditure` is that times the household's own `s07bq08/s07bq07a` iff unit and size match. There is **no recency filter** (`ehcvm.py:598`, module docstring).
- **Niger 2018-19 "Only previously valued"**: `Niger/2018-19/_/mapping.py:416-420`; `Niger/_/derivations.yml:709` (`computed-last-purchase-quantity`) and `:777` (`flagged-purchase-local-median`). These are 9,355 positive amounts priced from other households and 2,872 attempts that stayed NA [issue:2084]. A further 2,787 flagged rows were never revalued and stay NA.
- **Burkina 2021-22 components**: the panel (WB 6224) and the cross-section (WB 6277) are both bound in `food_acquired` (`Burkina_Faso/2021-22/_/data_info.yml:352`, `cs_i`). Cross-section households carry the `CS_` prefix, and grappes are disjoint across components (`Burkina_Faso/_/CONTENTS.org:2636`). The **#2054** exclusion: two panel bills of exactly 9,999 are served NA, so both rows are **gaps** today (`Burkina_Faso/_/CONTENTS.org:5330-5365`).
- **Mali 2018-19**: 3,357 rice-ration records are withheld (#1707, `Mali/_/CONTENTS.org:4422`). 59 + 37 mixed product keys sum a priced and an unpriced quantity (#2088, `Mali/_/CONTENTS.org:1126-1139`). Three food households are absent from the cover (#2001).
- **Recency**: a positive `s07bq08` does not prove a purchase within 30 days (#2087: 29 records). For gaps, Niger 2018-19 has 5,065 blank last bills over 30 days or never (`Niger/_/CONTENTS.org:1869-1885`). Burkina 2018-19 has 10,009 of 13,852 (`Burkina_Faso/_/CONTENTS.org:1298`). "No recency exclusion has been introduced" in either.

## §4 Invariants & assumptions

Repo-wide: `STANDING.md` §4. Task-specific:

1. **`valuation=None` is byte-identical** (`TestDefaultPathUnchanged`, `tests/test_own_production_valuation.py:96`). So is **every existing-rung call that does not name the new rung**: `food_acquired_valued` must take its pre-change path when the new rung is absent. **In a mixed call, each class's result equals its solo call**: `median_price` rows under `('median_price', 'purchase_gap_median')` are identical to the rows under `'median_price'` alone, attrs included, and likewise the other way round.
2. **Never pool across `t`.** `t` is an item key in `_median_price_rung` (`:3914-3923`). The new rung keeps `t` in every cell key, the national cell included. This also keeps one currency and one recall window per cell.
3. **Donor pools are fixed before any rung runs.** `pool = paid & measurable` is computed once from the **input** values (`:3743`). A value written by any rung is never a donor or an `own_price` input. With (5) this makes a mixed tuple **order-invariant** across the two rung classes. That is a test (§5.4).
4. **No recursion.** This follows from (3), and it must survive the implementation. The gap rung must not read `valued`, and it must not run a second time on its own output.
5. **Candidate classes are disjoint.** The non-purchase rungs take `~purchased & ~reported`; the gap rung takes `purchased & ~reported`. No row is ever eligible for both, so a row's `ValuationSource` names one rung.
6. **Unit rule (#1984) is shared.** A gap row whose `u` is a sentinel, currency-denominated, `''` or `'---'` is not filled. It is counted, as `purchases_without_unit` is today.
7. **Null geography never pools** (`_geo_key_tokens`, `:3507`). #2038 remains open: `''` is not nulled, and a partial join can float an integer `v`. The new rung inherits both and needs tests for the fall-through.
8. **Positional work on a RangeIndex** (`:3825-3841`). `food_acquired` may carry duplicate labels.
9. **attrs** are re-attached after relabel, market and convert (`country.py:11508-11518`). `valuation_sources` dies in multi-country `Feature`. `food_purchase_coverage` survives `Feature` through the private handoff (`_coverage_handoff`, `_food_expenditure_coverage.py`). So per-country after-valuation counts belong there.
10. **The #876 last-purchase unit value is a legitimate donor.** `derive_ehcvm_purchase_value` (`ehcvm.py:598`) is the household's **own** transaction (`s07bq08/s07bq07a`), priced only when the lot's unit and size equal the consumption unit and size. No other household enters it. The key `…::7day-purchase-at-last-purchase-unit-value` is stamped on **gap rows too** (`ehcvm.py:644`), so donor exclusion must never key on its presence.
11. **Index uniqueness gives "other buyers".** On an EHCVM frame indexed `(t, v, i, j, u, s)`, a household has at most one purchased row per `(t, j, u)`. A gap row's household therefore cannot donate to its own cell, and rows equal distinct households. On a frame with extra levels (a visit level) both fail. So the threshold counts **distinct `i`**, and a recipient's own household is left out of its own cell's count and median (§5.1).
12. **The served keys are not the research keys.** Research `j` = component + raw product code (`s07bq01`), and research `period` = wave + `vague`. The API has the harmonized `j` (`harmonize_food` Preferred Label; folds exist, e.g. Mali `Piment`), no pass, and no component. Research donors are **all** recent (`s07bq06 ∈ {1,2,3}`), unsuspect last-purchase lots priced in **their own** package. The served donors are only the lots whose package matched the consumption package, of any recency. Research packages also drop units 103/104/122/140/141 and sized kg/L (`weekly_prices.py`, `package()`), and research candidates exclude a bone-in/boneless change of cut. None of this is visible on the served frame.
13. **Cache: no edit to a fingerprinted symbol** (§5.2): `_unit_sentinel_mask`, `_is_currency_denominated`, `_level_or_column` (both defs), `derivations.parse_key` / `union_keys` / `MULTI_SEP`, anything in `ehcvm.py`, any `countries/*/_/*.py` or wave `data_info.yml`.
14. **The derived food tables stay unregistered** in `data_scheme.yml` (`CLAUDE.md` § "Derived Tables"). The rung touches `food_expenditures` only. `food_prices` and `food_quantities` take no `valuation=` and never see a filled amount, so a filled amount cannot become a price downstream.
15. **Each rung chooses its own geography columns.** `_median_price_rung` turns **every** column of `geo` into a rung (`for k, col in enumerate(geo.columns)`, `transformations.py:3887`). Adding `Rural` to the frame `_valuation_geo` returns would give `median_price` an extra rung in any call that also names the gap rung, which breaks (1). The gap rung receives its own `(Region, Rural)` selection; the frame `median_price` receives is unchanged.
16. **`derivation_inputs` re-walks raw ids.** `Country.derivation_inputs` runs `id_walk(..., state='raw')` on any frame indexed by `(t, i)` that lacks `attrs['id_converted']` (`country.py:4238-4247`). A fill record carries **served**, already-walked ids, and Burkina 2021-22 has chained ids (GH #1245), so a second walk would move households. The `inputs` callable must set `attrs['id_converted'] = True` or keep `i` out of the index. Test it on a chained id.

## §5 Reuse decision

| quantity | decision | reason |
|---|---|---|
| gap set | **extend** `food_acquired_valued`: a second candidate class, `purchased & ~reported & has_quantity & has_unit` | the same 0-to-NaN, #1984 unit and positive-quantity rules as the non-purchase candidates (`:3713`, `:3736-3744`); one function keeps one partition |
| donor pool | **reuse** `pool` (`:3743`), narrowed by a donor-eligibility mask | (3) and (4) of §4 come for free; the narrowing is the #2084 ruling |
| median ladder | **new** small ladder `_purchase_gap_prices` (Option A, R2) | `median_price_valuation` counts **rows** (`:9844-9847`) and **always** falls back to the national median (`:9860-9869`). Its docstring ties both to the WB crop replication. Editing it changes a methodology transform other callers use; wrapping it needs a private hook to undo its fallback (Option B, §6 R2) |
| geo join | **extract** the `(t,v)` join and its warning (`_median_price_rung`, `:3842-3902`) into a helper both rungs call | it is tested, it carries the #2038/#1998 checks, and it is read-time only (0 hashes, §5.2). `TestDegradedLadder` and `TestDefaultPathUnchanged` guard it |
| geography columns | **extend** `Country._valuation_geo` (`country.py:4597`) to also return `Rural` when the gap rung is requested, as a **separate** `(Region, Rural)` selection passed only to the gap rung (§4.15) | `Region` and `Rural` are in `cluster_features` for all six EHCVM rounds. Mali has no `District` in either round |
| key vocabulary (`t`, `j`, `u`) | **reuse** the served index | never pool across `t`; `u` carries the size (GH #1224) |
| per-row provenance | **reuse** `ValuationSource` (one new value) | the precedent of `own_price` and `median_price`; exempt by rule as "a per-row source column of its own" (`CLAUDE.md:828`) |
| registry record | **new** framework entry `::food_expenditures::purchase-gap-median` | ruled ("registered as a derivation"); the `::interview_date::…` precedent (§6 R9) |
| purchase coverage after valuation | **extend** `food_purchase_coverage` with an `after_valuation` block | the only per-country disclosure that survives a multi-country `Feature` (§4.9); input fields unchanged (`data-methods.md:436`) |
| gate | **extend** `_check_table_kwargs` (`country.py:1131-1146`) and the mirror at `transformations.py:4031-4036` | GH #1911: the one place a table-gated rule lives |

### §5.1 Recommended design (subject to the rulings in §6)

**API.**
- Add one rung name to `valuation=`, recommended spelling `'purchase_gap_median'` (R10). Add a new constant `PURCHASE_GAP_RUNGS = ('purchase_gap_median',)`. Leave `VALUATION_RUNGS` as the non-purchase rungs, so `_count_coverage`'s `imputed` (`_food_expenditure_coverage.py:386-387`) and the harness mirror keep their meaning. `VALUATION_SOURCES` gains the new value, so the partition still sums to `len(df)`. `_normalize_valuation_arg` accepts the union.
- **Basis rule, per rung.** Any member of `VALUATION_RUNGS` still requires `basis='total'`, with today's message. A tuple made only of gap rungs is valid under `basis='purchased'` (the default) and `'total'` alike. A mixed tuple under `'purchased'` raises `ValueError` and names the non-purchase rung, which would otherwise silently do nothing. Write the rule once, in `_check_table_kwargs`; repeat it in `food_expenditures_from_acquired` for direct callers.
- Tuple order remains precedence. The two classes are disjoint (§4.5) and the pools are fixed (§4.3), so the order *between* classes cannot change a value. Tests pin this.
- `Feature` needs no change: its gate is `_check_table_kwargs` (`feature.py:1316-1330`). `valuation=None` takes the untouched path.

**Method (`_purchase_gap_prices`, new, read-time).**
- **Recipients**: the gap class above. Zero amounts are included (R6).
- **Donors**: `pool` rows whose `Derivation` carries no key classed *estimated-from-others* (R7). Each donor's price is `Expenditure / Quantity` in its native `u`, unweighted, as in both the research and `median_price`.
- **Ladder**: `v` → `Region × Rural` → `Region` → national (R3). Every cell is keyed on `(t, j, u)` plus the geography. **If R3 is ruled (a), as V0 now recommends (§5.6):** the ladder is `v` → `District` → `Region` → national, read from `_valuation_geo` unchanged. The `(Region, Rural)` selection, the separate geo frame of §4.15 and the `Rural` warning below all drop out.
- **Support**: a rung serves a recipient when its cell holds **≥ 3 distinct donor households (`i`) other than the recipient's own**. Otherwise the row falls through. After the national rung the row stays **NA**; there is no unconditional fallback (R2). The recipient is left out only where its household donates to the same cell, which needs a visit-like extra index level (§4.11). That set is small, so recompute the median for those rows alone and count them (`self_excluded`). The floor is a module constant, `PURCHASE_GAP_MIN_HOUSEHOLDS = 3`. The transform's existing `threshold=` (default 10) keeps its meaning for `median_price` only, and the generated `Country` method exposes neither. A derivation function takes no options (`CLAUDE.md` § "Derived Values", "No options on a derivation function"); another floor is a re-derivation from `inputs`.
- **Geography**: the gap rung's own `(Region, Rural)` selection (§4.15), never added to the `geo` frame `median_price` reads. The key is a composite from `_geo_key_tokens` on each part. A null in any part gives a unique token, so the row falls through. `''` is a known #2038 residual. A country without `Rural` gets a shorter ladder and a `ValuationLadderWarning`, as `_valuation_geo` does for `District` today.
- **Output**: `Expenditure = price × Quantity`, `ValuationSource = 'purchase_gap_median'`, and `valuation_price`. Reported amounts are never touched.

**Disclosure.**
- `attrs['valuation_sources']` gains:
  - `purchase_gap_median` (in the partition);
  - `purchase_gaps` (recipients);
  - `purchase_gaps_without_unit`;
  - `purchase_gaps_from_zero`;
  - `purchase_gap_levels` (`{v, region_rural, region, national}`);
  - `donors_excluded` (`{key: rows}`).
- `food_purchase_coverage[c][w]['roles']['purchased']` gains an `after_valuation` block, present only when the gap rung ran:
  - `filled`;
  - `filled_from_zero`;
  - `remaining_gaps`;
  - `households_with_payment_and_gap`;
  - `households_completed`;
  - `filled_amount` (wave currency, unweighted).
- The input fields are unchanged.
- `attrs['derivations']` on a call that ran the rung gets `{country: {'::food_expenditures::purchase-gap-median': {'rows': filled, 'columns': ['Expenditure'], 'in': 'food_expenditures'}}}`. Merge it **directly**, not through `summary_for_frame`. That function lists every registered key a frame lacks at `rows: 0` (`derivations.py:615-635`), so a default call would appear to report a deletion. The **derived** path attaches no derivations summary to `food_expenditures` today: `attach_derivations` is called at `country.py:5987` and `:11664` only. But `:5987` is `_finalize_result`, which finishes every table it serves. That includes `food_expenditures` served by a **legacy** route, a country `_/` rule or script (`CLAUDE.md` § "A Failure Must Not Read as Absence": CotedIvoire, Nigeria, Tanzania and Togo have one for a food table). `records_for` hands framework entries to **every** country (`derivations.py:521-531`). So on a legacy-served `food_expenditures` the framework entry would be listed at `rows: 0`. That zero is honest for a call that did not run the rung, but it is the "deletion" shape. Accept it, or keep it off; R9 decides.
- **No `Derivation` column on `food_expenditures`.** The table has none today; it aggregates `(t, i, j, s)` and would need a union of keys. Row-level provenance lives in `food_acquired_valued` (`ValuationSource`) and in the registry's `inputs`.
- `inputs`: a process ledger filed by the Country wrapper. Each fill records `(country, t, i, j, u, level, donor_households, price)`, as `partial_date_inputs` reads `_DATETIME_LEDGER` (`datetime_parse.py:625`). Its ids are served ids, so the frame sets `id_converted` (§4.16). The raw survey variables behind a donor remain reachable through the country's own #876 `derivation_inputs`.

**Scope.** The rung is generic: any country whose `food_acquired` has purchased gaps (Malawi has 170 null and 643 zero [ledger:585]). The **accuracy claim** is EHCVM-only and must say so (R5).

### §5.1a As built (Phase 3), where it departs from §5.1

- **`VALUATION_SOURCES` is unchanged** (four values). `ALL_VALUATION_SOURCES` adds `purchase_gap_median`, and the extra counts (`purchase_gap_median`, `purchase_gaps`, `purchase_gaps_without_unit`, `purchase_gaps_from_zero`) appear only when the gap rung ran. Existing tests index counts over `VALUATION_SOURCES`, and §4.1 requires existing-rung attrs to stay as they were.
- **The gap detail rides in its own attr, `valuation_purchase_gaps`**: `min_households`, `levels`, `level_amounts`, `filled_from_zero`, `filled_amount`, `self_excluded`, `donors`, `donors_excluded`, `donors_unclassified`, `gaps_by_key`, `filled_by_key`. `valuation_sources` stays a flat map of row counts.
- **The geo join was not extracted.** `_purchase_gap_ladder` mirrors `_median_price_rung`'s `(t, v)` join and its checks, and warns with a gap-specific `ValuationLadderWarning` text. `_median_price_rung` and `_valuation_geo` are untouched, so the tested median path cannot move. `_valuation_geo`'s warning says "every row is still priced", which is false for the gap rung. The text is left alone because `bench/feature_audit/scan.py:320` parses it, and the docs say so instead.
- **The derived path does run `attach_derivations`.** §5.1 said it did not. `_finalize_result` finishes the derived `food_expenditures` too, so every derived call would list the framework entry at `rows: 0`. `_settle_purchase_gap_derivation` removes that listing unless the rung ran, and states `rows` (acquisition rows filled) when it did. `Feature`'s `period=` degrade re-attaches the summary on a slice, so `_settle_purchase_gap_slice` repeats the settle there. It also scales the `Filled_*` columns, because `recall.to_period` scales `Expenditure` alone.
- **Four donor classes, not two**: own-evidence, estimated-from-others, suspect-lot (Niger `computed-last-purchase-quantity`) and withheld (the `*-withheld` keys of CotedIvoire, Guinea-Bissau, Senegal and Togo).
- **`Filled_*` columns cover every rung of the country's ladder, in order**, whether or not it served a row. The amendment allowed "one column per rung that served any row". A fixed set per country keeps the schema stable across waves and calls.
- **The BF #2054 rows carry only the #876 key**, so no attr can separate them from other gaps. They are counted in V2 instead.

### §5.2 Cache cost

**[probe]** (`closure_probe.py`, `closure_probe2.py`, run with `PYTHONPATH` set to this worktree, `LSMS_SKIP_AUTH=1` and the import identity asserted).
- The probe took the union of `_build_registry._closure_parts` over every `_BUILD_TRANSFORMS` root (the `build_transforms_fingerprint` side). To that it added every `lsms_library` symbol imported by `countries/*/_/*.py` and `countries/*/*/_/*.py` (the `framework_imports_fingerprint` side, `country.py:2321-2322`, `:6298`). The union is 553 qualnames.
- None of these is in it:
  - `food_acquired_valued`, `_median_price_rung`, `_own_price_rung`, `median_price_valuation`, `food_expenditures_from_acquired`;
  - `_normalize_valuation_arg`, `_geo_key_tokens`, the `VALUATION_*` constants;
  - any `_food_expenditure_coverage` or `food_audit` symbol;
  - `_check_table_kwargs`, `_valuation_geo`.
- In the union, and therefore **not to be edited**:
  - `_unit_sentinel_mask`, `_is_currency_denominated` and `_level_or_column`, only through Ethiopia, GhanaLSS and Uganda (their `nutrition` scripts import the kg ladder, GH #1509);
  - `derivations.parse_key`, `union_keys`, `MULTI_SEP` and their neighbours.
- `.yml` is not a build input (`_BUILD_INPUT_SUFFIXES`, `country.py:1860`), so the framework entry in `lsms_library/derivations.yml` is free. The same holds for `food_audit` / `scan.py` edits.

**Expected: 0 hashes move**, if the patch respects §4.13.

**Stash-probe** (cheap, local, no data read):
1. Make two scratch clones, at base `c7ea2da23` and at the PR head.
2. For every country, compute `Country._table_cache_hash(t)` for each declared table, `Wave._input_hash(table)` for each wave-table, `build_transforms_fingerprint(t)` and `framework_imports_fingerprint`.
3. Diff the two. Expect 0 moved.
4. **Positive control**: one no-op statement in `_unit_sentinel_mask` must move exactly Ethiopia, GhanaLSS and Uganda.
5. **Negative control**: a no-op in `food_acquired_valued` moves 0.

**Ruled cold measurement** (burst): a cold `food_acquired` build of BF, ML and NE at the head in a private `LSMS_DATA_DIR`, with wall time and frame-equality against base. If the stash-probe reads 0, this confirms that nothing re-warms. It is not a re-warm budget.

### §5.3 Validation plan

**Run locally** (≤ 4 cores, no cold build):
- the synthetic tests (§5.4);
- the stash-probe (§5.2);
- the closure probe (done, [probe]).

**Burst node, in this order.**
- **V0, before library code: ablate the research harness.** Rerun `weekly_prices.py` from `bills-with-gaps-replay.zip`, one departure at a time, against its baseline: **23,514 bills completed, 105,592 lines estimated, 425,262 / 634,395 = 67.0% held-out within ×1.25** (sums of `comparison.csv`, [research]). The arms:
  - (i) donors = matched lots only, any recency (the served frame, R1 D1);
  - (ii) `j` = harmonized label, not the product code;
  - (iii) no pass key;
  - (iv) components pooled above `v`;
  - (v) ≥ 10 rows with the national fallback, against ≥ 3 households with none;
  - (vi) ladder (a) against (b) of R3;
  - (vii) the #1984 unit rule against the research `package()` exclusions;
  - (viii) zero amounts and the BF #2054 rows as recipients.
  Report per round: bills completed, lines filled, ×1.25 on donor tests, and ×1.25 reweighted to the gaps' package and location mix. This prices each departure before any code exists, and decides R1, R3 and R4.
- **V1**: the ruled cold build and the stash-probe confirmation (§5.2).
- **V2**: API coverage per round, before and after. Report partial bills, lines filled per ladder level, amount added, and donors excluded per key. Compare it with V0's S_a after restricting both to the research's package universe. Report the remaining differences listed in §5.6's limits; they are not expected to vanish, so this is not a row-for-row parity check.
- **V3**: API accuracy. Run a 5-fold household holdout (seed 20261217, folds within `v` as the research did). Mask a fold's purchased amounts, run the rung with that fold excluded from donors, and score ×1.25 against `Expenditure/Quantity`, plain and reweighted. **Limit: this scores donor lots, not gaps.** Gap rows are selected (a different package or recency), so the score transfers only under the reweighting assumption.
- **V4**: coverage only, all other countries with purchased gaps (`Feature('food_expenditures')(…, valuation='purchase_gap_median')`). Many need cold builds.
- **V5**: parity. For every country, `valuation=None` and each existing-rung call must be frame-equal to base, with equal attrs.

### §5.4 Test plan

**Synthetic** (new file `tests/test_purchase_gap_valuation.py`; no data):
- **Gap set**: blank and zero purchased amounts are filled. Currency, sentinel, `''` and `'---'` units are not filled and are counted. `Quantity` ≤ 0 or NaN is not a gap. Non-purchased rows are never touched by this rung.
- **Support**: 2 donor households fall through and 3 serve. One household with two rows in a cell (an extra index level) counts once. A national cell with 2 households stays NA and is counted under `none`. There is no fallback.
- **`t`**: donors in another wave are never used, the national cell included.
- **Ladder**: the order is `v` → `Region×Rural` → `Region` → national. A null geo part falls through. A missing `Rural` warns and shortens the ladder. Add the #2038 cases (`''`, an integer `v` floated by a partial join) as `xfail(strict=True)` pinned to #2038, not silently passing.
- **Donors**: a row carrying `Niger::food_acquired::flagged-purchase-local-median`, alone or `MULTI_SEP`-joined, is not a donor. A row carrying only the #876 key is. Add a **drift test**: every registered `food_acquired` key whose `columns` include `Expenditure` must be classified (R7), or the test fails.
- **No recursion and order invariance**: every permutation of `('own_price', 'median_price', 'purchase_gap_median')` gives the same frame. Filled amounts never appear in `pool`.
- **Mixed equals solo** (§4.1, §4.15): with a geo frame that has `District`, `Region` and `Rural`, the non-purchase rows of a mixed call are identical to a `median_price`-only call, attrs included (`valuation_geo_levels` unchanged). The purchase rows are identical to a gap-only call.
- **Own household left out** (§4.11): on a frame with a visit level, a recipient whose own household donates to the cell needs three *other* households.
- **Wave subsets**: `waves=[w]` equals the `t == w` slice of the all-waves call (follows from §4.2).
- **`inputs` and chained ids** (§4.16): `Country.derivation_inputs('::food_expenditures::purchase-gap-median')` does not move a chained id.
- **Reported rows untouched**, in the shape of `TestReportedRowsUntouched` (`tests/test_own_production_valuation.py:374`).
- **API**:
  - the gap rung works under `basis='purchased'` and `'total'`;
  - a mixed tuple under `'purchased'` raises `ValueError`;
  - another table raises `TypeError`;
  - an unknown name raises `ValueError`;
  - `Feature` refuses up front (`test_gh1911`);
  - update `_gate_refusal` (`tests/test_gh1906_feature_audit_harness.py:745`) and `KWARG_GRID` (`bench/feature_audit/scan.py:164`) together.
- **Default parity**: `valuation=None`, and every existing-rung call, is byte-identical to base, attrs included (extend `TestDefaultPathUnchanged`).
- **attrs**: the partition sums to `len`. The new counts are right. `food_purchase_coverage` input fields are unchanged and `after_valuation` is correct. The derivations attrs appear only on calls that ran the rung.
- **Failure is not absence**: an exception raised inside the rung propagates (`country.py:11430`).
- **Registry**: the framework entry loads (`REQUIRED_FIELDS`), and its `function` and `inputs` resolve (`tests/test_derivations.py` drift test).

**Cache-gated** (`requires_s3` / warm root):
- For each of the six EHCVM rounds:
  - no reported amount changes;
  - filled lines > 0;
  - partial bills after < before;
  - Niger 2018-19 local-median rows never donate (spy on the donor mask).
- `Feature(['Mali', 'Niger'])` keeps `food_purchase_coverage[...]['after_valuation']` per country.

### §5.5 Findings that contradict issue 2147 or the docs

1. **"Unreachable: 8,621" overstates.** The research's own `ladder` column counts bills whose gaps include over-30-day purchases. `weekly_prices.py`'s `candidate` admits `s07bq06 ∈ {1,2,3,4}`, and `only_older = whole(reason == 'older')`. By pigeonhole, `ladder − (partial − only_older)` is a lower bound on only-older bills the ladder completes [research, arith]:
   - BF 2018-19: 3,987 − 2,490 = **1,497**;
   - BF 2021-22: **1,096**;
   - ML 2021-22: **871**.
   So at least 3,464 of the 8,621 are reached by the ladder. **V0 counts them directly: 7,598 (§5.6, finding 7).** "Unreachable" holds for physical conversion and spelling, which need the household's own last purchase. It does not hold for a price ladder.
2. **The 23,514 coverage and 67–69% accuracy do not transfer to the API as built.** The served frame differs in donors, keys and recipients (§4.12).
   - The served donor pool is ≤ 723,729 − 117,035 = 606,694 non-gap purchased rows, before the #1984 unit rule and the 9,355 Niger exclusions [ledger:1985, issue:2084, arith]. The research scored 634,395 held-out donor lots [research].
   - The difference is the unmatched last-purchase lots: up to 61,488 lines with a positive bill and a failed unit comparison [ledger:1985].
   - Those lots sit in the *purchase* package's cells. The gaps ask for the *consumption* package's cells, so where the loss bites is unmeasured. V0 (i) measures it.
   - The research also holds out a fifth of donors, which makes its coverage conservative. The net direction is unknown.
   - **V0 measured it (§5.6, finding 1):** 58,049 of 643,242 research lots are unmatched, and D1 costs 841 bills.
3. **Accuracy is scored on donor lots, not on gaps** (V3 limit). The issue's reweighted 65.7% is the research's ladder-step-only row. V0's step-weighted figure, 63.5% for B0 and 61.6% for S_a, is the conservative headline (§5.6, finding 6).
4. **BF #2054**: the two 9,999 panel bills are served NA, so they are gaps the rung would fill. The research excluded them as `burkina_excluded`.
5. **#2147 "each rung needs ≥3 other buyers of the same food, component, pass …"**: there "food" is the raw product code. The API's `j` is harmonized, and pass and component are not served (R4).
6. **Docs that must change with the implementation**:
   - `data-methods.md:39` ("`valuation=` … (with `basis='total'`)") is generated from `doc_parts`, so edit `country.py` and re-run `make docs-gen`;
   - the `food_acquired_valued` docstring ("deliberately not a candidate");
   - `docs/guide/country.md` § "How complete is a food bill?".
   Not a contradiction: `data-methods.md:445` concerns non-purchase roles.
7. **Hazard, not a contradiction**: `_level_or_column` is defined twice (`transformations.py:3498`, `:4903`), and the second shadows the first. Editing `:3498` is a no-op. Editing `:4903` moves three countries' hashes.

### §5.6 V0 ablation of the research ladder (run 2026-12-17)

**Setup.**
- Compute node `n0041.savio4`, job 43407955.
- Clone of REF `feature/2147-purchase-gap-valuation` at `b8160b864`, whose library code is `c7ea2da23`.
- A private data root. Its 18 EHCVM blobs (`s00_me_*`, `s07b_me_*`, `ehcvm_nsu_*`) were prefetched through `local_tools._ensure_dvc_pulled` and md5-verified.

**Baseline reproduced.** The unmodified `python -B weekly_prices.py` printed `medians.csv` byte for byte in all six rounds (`diff` empty, `harness_rc=0`).

**The driver.** `v0_ablation.py` imports the harness unchanged and varies one thing at a time. Each `S_*` arm combines several changes. The driver's own B0 equals the harness ladder in bills, lines, tests and hits in every round.

**Measures.**
- **Bills**: partial households with every gap filled.
- **Lines**: candidate gap lines filled.
- **×1.25**: the share of held-out last-purchase lots priced within ×1.25, using the research's five household folds.
- **Common**: the tests both the arm and B0 price, so the arm's effect on shared fills is separate from the quality of the fills it adds.
- **Added**: tests only the arm prices, and their hit rate.
- **Gap-mix scores**, the research's mix adjustment: weight each group of tests by the number of estimated candidate gaps in the same group.
  - *step* groups by the rung that serves the estimate.
  - *step×pkg* groups by rung, product and package.
  - *pkg* groups by product and package only. This is the held-out set matched to the gaps' item/unit mix that the coordinator asked for.

| arm | change against B0 | bills | lines | ×1.25 | step | step×pkg | pkg | common: arm / B0 | added: tests at ×1.25 |
|---|---|---:|---:|---:|---:|---:|---:|---|---|
| B0 | research ladder | 23,514 | 105,592 | 67.0 | 63.5 | 67.0 | 69.5 | — | — |
| i | D1: donors are the matched lots, any recency | 22,673 | 103,819 | 66.3 | 62.4 | 66.8 | 69.1 | 66.3 / 66.8 | none |
| ii | ≥ 10 rows + national fallback | 26,040 | 109,573 | 66.1 | 62.8 | 66.3 | 68.0 | 66.4 / 67.0 | 5,859 at 40.8 |
| ii | ≥ 3 + national fallback | 26,040 | 109,573 | 66.8 | 62.7 | 66.4 | 68.6 | 67.0 / 67.0 | 5,859 at 40.8 |
| ii | ≥ 10, no fallback | 19,584 | 97,637 | 66.9 | 64.7 | 68.3 | 70.2 | 66.9 / 67.6 | none |
| ii | ≥ 3 local, ≥ 10 national | 20,150 | 98,881 | 67.5 | 64.8 | 68.3 | 70.8 | 67.5 / 67.5 | none |
| ii | no national rung | 14,644 | 84,443 | 68.6 | 67.4 | 71.4 | 72.1 | 68.6 / 68.6 | none |
| iii | ladder (a) `v`→District→Region→nation | 23,514 | 105,592 | 67.2 | 63.7 | 67.3 | 69.7 | 67.2 / 67.0 | none |
| iii | ladder (c) | 23,514 | 105,592 | 67.2 | 63.6 | 67.1 | 69.6 | 67.2 / 67.0 | none |
| iv | no pass (`period` = wave) | 25,674 | 109,156 | 65.9 | 62.5 | 65.5 | 67.6 | 66.1 / 67.0 | 4,109 at 42.6 |
| iv | no component | 23,898 | 106,204 | 67.2 | 63.5 | 67.1 | 69.5 | 67.2 / 67.0 | 1,730 at 42.5 |
| iv | neither | 25,995 | 109,633 | 66.0 | 62.5 | 65.5 | 67.6 | 66.2 / 67.0 | 5,003 at 43.2 |
| **S_a** | **D1 + (a) + ≥ 3, no fallback + no pass + no component** | **25,234** | **108,325** | **65.5** | **61.6** | **65.5** | **67.4** | 65.7 / 66.8 | 4,357 at 42.3 |
| S_b | S_a with ladder (b) | 25,234 | 108,325 | 65.3 | 61.6 | 65.3 | 67.3 | 65.5 / 66.8 | 4,357 at 42.2 |
| S_a10 | S_a with ≥ 10 at the national rung | 22,321 | 103,243 | 65.8 | 62.5 | 66.2 | 68.2 | 65.9 / 66.9 | 1,930 at 46.6 |
| S_a0 | S_a with no national rung | 17,554 | 92,870 | 66.6 | 64.5 | 68.5 | 69.5 | 66.6 / 67.6 | 1,175 at 50.3 |
| S_existing | D1 + (a) + ≥ 10 + fallback + no pass + no component (today's `median_price` on a served-like frame) | 27,136 | 111,024 | 64.4 | 61.7 | 65.0 | 66.0 | 64.7 / 66.8 | 6,687 at 41.1 |

Arm (i) restricted to recent purchases (`s07bq06` ∈ {1,2,3}) gives identical results: 585,193 of the 585,194 matched lots are already recent.

S_a per round, bills (B0) and ×1.25 (B0):

| | BF 2018-19 | BF 2021-22 | ML 2018-19 | ML 2021-22 | NE 2018-19 | NE 2021-22 |
|---|---|---|---|---|---|---|
| bills | 4,088 (3,987) | 5,765 (5,053) | 3,943 (3,722) | 3,501 (3,297) | 3,096 (2,813) | 4,841 (4,642) |
| ×1.25 | 65.5 (65.4) | 61.8 (62.2) | 61.4 (63.6) | 68.2 (69.3) | 67.2 (69.9) | 71.3 (74.7) |

Held-out ×1.25 by the rung that serves the estimate, with each rung's share of the tests and of the candidate gap fills:

| rung | B0 ×1.25 | B0 tests / fills | S_a ×1.25 | S_a tests / fills |
|---|---:|---:|---:|---:|
| `v` | 74.8 | 39% / 22% | 75.1 | 37% / 20% |
| Region × Rural (B0), District (S_a) | 64.9 | 48% / 51% | 64.1 | 34% / 35% |
| Region | 56.3 | 5% / 7% | 57.2 | 24% / 30% |
| nation | 48.2 | 8% / 20% | **45.2** | 5% / 14% |

In S_a the national rung serves 15,455 lines and decides 7,680 bills. Its tests score 44.2% where the national cell holds 3–9 donors (8,250 tests) and 45.6% where it holds ≥ 10 (23,359 tests).

With the full donor pool (no fold held out, i.e. what the rung would serve), S_a fills 109,040 candidate lines on 25,684 bills. Over every served gap that has a research package, including zero amounts, `never` and the BF #2054 rows, it fills 111,352 lines worth 108,696,633 FCFA. These are unweighted 7-day amounts across the six rounds; all three countries use the West African CFA franc.

**Findings.**
1. **R1, donors.** D1 costs 841 bills (−3.6%), 1,773 lines, and 0.5 pt on the shared tests.
   - The loss is concentrated in Niger 2018-19: −326 bills (−11.6%). There, 15,088 of the 69,112 research donor lots have no matched consumption package.
   - Across the six rounds, 58,049 of 643,242 research lots are unmatched. That is the measured form of §5.5 item 2's "up to 61,488".
   - On the **donor** side, recency is invisible under D1 and costs nothing. A last-purchase bill is only asked for a purchase in the last 30 days, so every matched lot but one is already recent.
   - On the **recipient** side, D1 cannot tell the `never` lines from other gaps, so it fills them (R6(iv)).
   - D3 could buy back at most these 841 bills and 0.5 pt.
2. **R2, support.**
   - The national fallback adds 2,526 bills. The 5,859 tests that only it prices score **40.8%**.
   - A ≥ 10 floor loses either way, because estimates move to coarser rungs.
     - With no fallback, it costs 3,930 bills and scores 66.9 against B0's 67.6 on the same tests.
     - With the fallback, it degrades the shared fills from 67.0 to 66.4.
   - ≥ 3 locally with ≥ 10 nationally costs 3,364 bills and scores 67.5 against B0's 67.5 on the same tests. Its higher plain rate is selection, not accuracy.
   - **The real lever is the national rung, not the floor.** The national fills score about 45% whatever the floor: 44.2% for 3–9 donors and 45.6% for ≥ 10. That is the band of the fallback fills (40.8%), and of the 1–2-report region medians the Niger "Region floor of 3" ruling rejected (48.5% and 43.1%, `Niger/2018-19/_/mapping.py:430-437`).
   - So the menu, under S_a:
     - (b) keeps the national rung at ≥ 3: 25,234 bills, 61.6% step-weighted.
     - (c) raises its floor to 10: 22,321 bills (−2,913). The national fills it keeps score no better. (c) is dominated.
     - (d) drops the national rung: 17,554 bills (−7,680), 64.5% step-weighted.
   - It matters for R6(ii): every failed-local-median fill in Niger is national, so (d) fills none of them.
3. **R3, geography. Coverage cannot differ, by construction.** With no fallback and one floor at every rung, any finer cell holding ≥ 3 donors lies inside a national cell holding ≥ 3. So the national rung alone decides coverage, and only accuracy moves.
   - Accuracy is indistinguishable: (a) scores 67.2 against (b)'s 67.0 plain, 65.5 against 65.3 under S, and 61.6 for both step-weighted.
   - Mali has no `District`, so (a) degrades there to `v` → Region → nation. It does no worse: 71,953 against 71,888 hits in 2018-19, and 71,992 against 71,924 in 2021-22.
   - So choose on simplicity. (a) is today's `_valuation_geo`, so the gap rung needs no `Rural`, no separate geo frame, and none of the §4.15 hazard.
4. **R4, keys.**
   - Dropping the pass adds 2,160 bills. It costs **0.9 pt on the shared tests** (67.0 → 66.1), and the 4,109 tests it adds score 42.6%. Niger 2021-22 bears most of the cost: 74.7 → 72.4.
   - Dropping the component (BF 2021-22 only) adds 384 bills and gains 0.2 pt.
5. **Every arm's added fills score 41–50%,** far below the 67% average. A rung extended to thinner or coarser cells adds coverage at about two-in-five accuracy.
6. **The gap mix is the honest headline.**
   - Weighting tests by the rung that serves the gaps lowers B0 from 67.0 to **63.5**. Gaps resolve far more often at coarse rungs: in Niger 2018-19, 32% of B0's gap fills are national against 6% of its tests.
   - Adding product and package to the weights restores 67.0.
   - The issue's "reweighted to the gaps' package and location mix: 65.7%" is in fact the research's **ladder-step-only** row, over the 68,011 gaps both the ladder and Capéau–Dercon price. The research's own `+ Package` row is 69.0% (65,891 gaps), and `+ Area` is 68.3% (57,940 gaps), as summed from `index.html`.
   - The figures here are over all estimated candidate gaps (105,592), not that subset.
   - Weighting by item and unit alone (*pkg*) gives 69.5% for B0 and 67.4% for S_a. That flatters the rung: it gives the gaps' items, but leaves the tests at the fine rungs where tests sit and gaps mostly do not.
   - The research's 65.7% was not re-run on its 68,011-gap subset. That subset needs the Capéau–Dercon estimates, i.e. `--metrology`.
   - **For the recommended S_a: 65.5% plain, 67.4% pkg, 65.5% step×pkg, 61.6% step-weighted.** Quote the step-weighted figure as the conservative one.
7. **The "unreachable 8,621" check.** Columns `ladder`, `partial` and `only_older` of `comparison.csv`; the bound is `ladder − (partial − only_older)`, floored at 0. The last column is the direct count from the driver.

   | round | ladder | partial | only_older | bound | completed |
   |---|---:|---:|---:|---:|---:|
   | BF 2018-19 | 3,987 | 4,618 | 2,128 | 1,497 | 1,946 |
   | BF 2021-22 | 5,053 | 7,250 | 3,293 | 1,096 | 2,719 |
   | ML 2018-19 | 3,722 | 4,973 | 874 | 0 (−377) | 826 |
   | ML 2021-22 | 3,297 | 4,133 | 1,707 | 871 | 1,530 |
   | NE 2018-19 | 2,813 | 5,336 | 159 | 0 (−2,364) | 144 |
   | NE 2021-22 | 4,642 | 5,222 | 460 | 0 (−120) | 433 |
   | **total** | 23,514 | 31,532 | **8,621** | **3,464** | **7,598** |

   The research ladder completes **7,598 of the 8,621 (88%)** in held-out mode. The research's own `index.html` agrees: the ladder prices 47,345 of 50,443 over-30-day lines (`old_blank` and `old`, summed). "Unreachable" holds only for physical conversion and spelling. (Mali 2021-22's `old_blank` is also 8,621. That is a coincidence.)
8. **Niger 2018-19, R6(ii) (ruled).** Under S_a with the full donor pool, in unweighted 7-day FCFA:
   - **never revalued**: 2,330 of 2,787 rows, **2,802,746 FCFA**. Across arms: 1,890–2,458 rows and 1.79M–3.02M.
   - **failed local median**: 2,107 of 2,872 rows, **3,391,328 FCFA**. Across arms: 1,274–2,287 rows and 0.83M–3.60M.
   - Together that is 4,437 rows and 6,194,074 FCFA.
   - Every flagged lot is excluded from the donors: D1 drops flagged lots, and B0 drops `suspect` ones.
   - **Every failed-local-median fill comes from the national rung**: 2,107 rows and 3,391,328 FCFA. The national rung's held-out tests in Niger 2018-19 score 43.8% (1,789 of 4,083).
   - The never-revalued fills spread over the rungs: `v` 219 rows, District 797, Region 647, nation 667.
   - With ≥ 10 at the national rung (S_a10), the rung fills 2,147 never-revalued rows (2,546,519 FCFA) and 1,746 failed ones (1,970,358 FCFA).
   - With no national rung (S_a0), it fills 1,663 never-revalued rows (2,118,629 FCFA) and **no** failed ones.
   - The served frame already separates the two categories, both with NA `Expenditure`. A never-revalued row carries `computed-last-purchase-quantity` beside its #876 key (`mapping.py:595-601`). A failed row also carries `flagged-purchase-local-median` (`:636-679`). The local-median key is the discriminator, so the separate category needs no new marker.
   - V0 can request only rows inside the research's package universe: 2,664 of the 2,787 and 2,814 of the 2,872.

**Limits: S_a is served-like, not served-equivalent.**
- `j` is the product code, not the harmonized label.
- `package()`'s exclusions (sized kg and litre packages, codes 103/104/122/140/141, sizes outside 0–6) are never requested, so bills holding them cannot complete.
- Each `(period, j, u)` cell holds at most one lot per household. That is asserted in every pool and keying, so V0 cannot separate "≥ N rows" from "≥ N households".
- District is `(s00q01, s00q02)` from the cover, while the served `District` comes from `cluster_features`.
- The #1984 unit rule is not applied.
- Recipients are the research candidates, which excludes zero amounts, `never` and the BF #2054 rows.

So §5.3's "V2 should match V0 to the row" is withdrawn. V2 is compared with S_a after restricting both to that universe, and the differences above are reported, not expected to vanish.

**Provenance.**
- Harness copy: `/global/scratch/users/ligon/tmp/laneA-v0/harness/` (`SHA256SUMS` verified).
- Driver: `/global/scratch/users/ligon/tmp/laneA-v0/v0_ablation.py`, sha256 `43c5b6a0d99a5b6e937a073e09fb41d4dc499fb17e33ea301a86e60ec2b7b9c0`. Also `prefetch.py` and `summarize.py` in the same folder.
- Aggregate JSON (no household rows): `/global/scratch/users/ligon/tmp/sue-compute/out/laneA-v0/v0e/`.
- Reproduction: `/global/scratch/users/ligon/tmp/sue-compute/out/laneA-v0/medians.repro.csv`.
- Earlier runs (`v0/`, and `v0c/` without the no-national arms or the Niger rung detail) gave identical numbers on every shared arm. `v0c` and `v0e` were compared field by field.

## §6 Open questions for the human (rulings)

Each item gives the options, a recommendation, and what it blocks.

**Rulings, 2026-12-17** (recorded at the start of Phase 3):
- **R2, maintainer: "Keep national, disclosed".** Option (b): at least 3 distinct other households at every rung, the national one included. No unconditional fallback: a row no rung reaches stays NA. Every filled row carries the rung that served it.
- **R6(ii), maintainer: "Okay to revisit Niger ruling"** (detail under R6 below).
- **R1, R3-R10, scrum master, taking this ledger's recommendations:** R1 D1; R3 (a); R4 (a); R5 generic, with accuracy stated as EHCVM-only; R6 fill (i)-(iii), counted separately; R7 a classification map with a drift test; R8 existing rungs unchanged, the inconsistency documented under #2084; R9 (a) plus (d1), accepting `rows: 0` on legacy-served frames; R10 `valuation='purchase_gap_median'` under `basis='purchased'` and `'total'`.
- **R9 amendment. Sue (scrum master), 2026-12-17: implementing the disclosure condition of the maintainer's 'Keep national, disclosed' ruling.** Disclosure at the acquisition grain alone (d1) does not let a user drop national fills from `food_expenditures`, where a summed row hides its fills. So, on calls with `valuation='purchase_gap_median'` only, `food_expenditures` carries the filled amount by rung, and "Expenditure excluding national fills" needs no item-level work. The unfilled part stays implicit (`Expenditure` minus the fills). Default and existing-rung calls gain no column. `attrs` summarise rows and amount per rung. (d1) stays.
  - As built: `Filled_v`, `Filled_District`, `Filled_Region`, `Filled_national` (those of the country's ladder), declared `optional: true, monetary: true` under `Columns: food_expenditures` in `lsms_library/data_info.yml`.
  - The message of commit `ddf739c23` calls this amendment the maintainer's. That is wrong; `9fac0c811` corrects the attribution in the code, and the published message cannot be rewritten.
- **R11, maintainer, 2026-12-17: option (b), "Leave it blank, counted".** A gap whose quantity Site Q flags is not priced. It stays NA, as it is without the rung, and is counted beside `purchase_gaps_without_unit`. Site Q itself still never changes a served value. As built (`cf13ccfb5`):
  - The verdict is Site Q's own. `audit_quantities`' cell ladder and reference moved into `_screen_cells`, its tail test into `_tail_verdict`; the audit and the new public `quantity_audit.implausible_quantities(df, column, *, table, tail='high')` both call them, so a row's verdict has one definition. The rung evaluates it on the whole frame `food_acquired_valued` receives (every `s`, every wave given), which is the frame the read-time audit sees.
  - ~~Upper tail only~~ and ~~recipients only~~ were my choices at `cf13ccfb5`; both are superseded by the next bullet. At `cf13ccfb5` the low tail would have named 11 of the fills R11 kept, all tiny: Nigeria 8 (NGN 5.40 in all), Burkina Faso 2 (FCFA 7), Senegal 1 (FCFA 1.50) (`slurm_logs/gh2147_purchase_gap/r11_lowtail.json`).
  - **Both tails, and a flagged row does not donate. Sue (scrum master), 2026-12-18, applying R11 as written** ("a gap whose quantity Site Q flags": the lower tail, `audit_near_zero`, GH #1493, is a Site Q flag too). A gap flagged in either tail is left blank, counted per tail. A purchase whose quantity Site Q flags in either tail is removed from the donor pool, because its `Expenditure / Quantity` is wrong by the same factor and one such price can move a three-household median; the rows removed are counted as `donors_excluded_implausible_quantity`. Built in `e97b6a537`.
  - The per-wave count in `after_valuation`: kept (scrum master, 2026-12-18).
  - Disclosure: `valuation_sources['purchase_gaps_quantity_implausibly_high']` and `['purchase_gaps_quantity_implausibly_low']` (rows; the unit rule applies first, so these are disjoint from `purchase_gaps_without_unit`, and from each other); `valuation_purchase_gaps['quantity_implausibly_high']` and `['quantity_implausibly_low']`, each with `rows`, `priceable` (the rows a rung would have priced), `amount` (what it would have filled), `levels` and `by_key`, plus `donors_excluded_implausible_quantity`; per wave, `after_valuation['withheld_quantity_implausibly_high']` and `['withheld_quantity_implausibly_low']`, which survive `Feature()`; per row, `food_acquired_valued`'s `valuation_withheld`. `transformations.PURCHASE_GAP_WITHHELD` maps each tail to its reason. The registry entry's rule and assumption cite this ruling and the reading.
- **Coordinator rulings on the PR #2154 review (Sue, scrum master, 2026-12-18).** These are the coordinator's decisions, not the maintainer's.
  - *Finding 1, Ethiopia's `District`.* In the new rung only, key the District step on `(Region, District)` wherever both columns exist. R3 was a coordinator ruling, so this is not escalated. `median_price` stays byte-identical; its same defect goes to a separate issue.
    - As built: `transformations.PURCHASE_GAP_QUALIFIED_GEO = {'District': 'Region'}`, applied in `_purchase_gap_ladder` only.
    - **My reading, not the ruling's text, for the coordinator to confirm:** a cluster with a `District` and no `Region` has no District step (the pair is missing, so its token is unique and falls through). The alternative is to key such a cluster on the bare label. The measured cost of the choice is in "Review round 1" below.
  - *Finding 3, 0-row frames.* Settle the record on the proven-empty route too, or have the attach skip the key unless the rung ran; prefer `country.py`'s food-serving functions. As built: `_finalize_result`'s derivations step is now `country._attach_table_derivations`, which runs the attach and then `_food_expenditure_coverage._unlist_purchase_gap_entry`. Every route meets there.
  - *Finding 4.* Fix the false "national rung is an unconditional fallback" warning for calls that run `purchase_gap_median`; keep the text of `own_price` / `median_price` calls. Do NOT narrow the broad `except` in `_valuation_geo` in this PR (it would change `median_price`'s failure behaviour); the coordinator files that. Say in the PR body and the guide that if `cluster_features` fails, the rung degrades to the steps that remain, with a warning.
  - *Finding 2.* Replace "does not pool waves, survey passes or components" with what R4 decided and its measured cost.
  - *Finding 5.* Update the guide's totals to the new head.
  - *Finding 6.* Tests for "only purchases donate", `Country(period=...)` rescaling `Filled_*`, the `u` key, a fill never donating at a later step, a null `v` or `j` never pooling; replace `test_a_filled_amount_never_donates`; run each against a mutation of its rule.
  - *Finding 7.* `derivation_inputs(KEY, wave=...)` filters or refuses (I chose **filter**); narrow the three skip-on-any-exception handlers; fix the floor docstring.
  - Row-level listings already committed under `slurm_logs/gh2147_purchase_gap/` (2 in `r11_nigeria.txt`, 2 BF #2054 lines in the `summary_*.txt` files) stay; no further row-level dumps.

- **R1. Donor pool (the master fork).** It decides coverage, whether recency is visible, the pass key, the cache cost and the accuracy claim.
  - **D1**: the served frame only, read-time, generic, 0 hashes. Donors are the matched lots; recency is invisible.
  - **D2**: EHCVM read-time supplement. Re-read the last-purchase lots through `ehcvm.inputs_last_purchase` on each call, in their own package, mapped to the served `u` spelling. That is slow (a raw re-read per call), adds EHCVM-specific code, and still costs 0 hashes.
  - **D3**: serve the last-purchase lot and the recency code as optional columns of EHCVM `food_acquired`. This edits `ehcvm.py`, which re-warms all 8 EHCVM countries cold. It needs a canonical-schema decision, and it makes recency and "never" exclusions possible.
  - **Recommend D1.** V0 (§5.6, finding 1): D1 costs 841 of 23,514 bills and 0.5 pt on the shared tests, and the invisible recency costs nothing. V0 does not justify D3. **Blocks**: everything.
- **R2. Support and fallback.**
  - (a) reuse `median_price_valuation` as is: ≥ 10 rows, unconditional national fallback;
  - (b) ≥ 3 distinct households at every rung, national included, else NA;
  - (c) ≥ 3 locally and ≥ 10 nationally;
  - (d) ≥ 3 at every rung **without a national rung**, else NA (added after V0).
  - **Recommend (b), with the national rung disclosed per row** so a user can drop it. V0 (§5.6, finding 2):
    - The fallback adds 2,526 bills whose new fills score 40.8%.
    - The national rung scores about 45% whatever its floor, so (c) costs 2,913 bills and buys no accuracy. (c) is dominated.
    - (d) is the consistent choice **if** the maintainer applies the band the Niger floor ruling rejected (43–48%). It costs 7,680 of S_a's 25,234 bills, and fills none of R6(ii)'s 2,872 failed-local-median rows.
    - This is a close call and the maintainer's to make. Recommending (b) with per-row disclosure also leans R9 towards a per-row rung.
  - (b) is the research ladder. The ruled Niger #1708 precedent shares its floor of 3 but stops at the region, as (d) does (≥ 3 at cluster and region, else NA; held-out evidence at `Niger/2018-19/_/mapping.py:422-437`).
  - Implementation **Option A**: a new ~30-line ladder (§5). **Option B**: call `median_price_valuation(threshold=3)` and use `_observe_cells` to mask its unconditional-fallback rows. Option B adds no ladder code, but it counts rows and leans on a hook whose comment scopes it to the food audit (`transformations.py:9853-9856`). **Recommend A.** **Blocks**: method.
- **R3. Geography.**
  - (a) `v` → `District` → `Region` → nation (today's rungs);
  - (b) `v` → `Region × Rural` → `Region` → nation (research);
  - (c) `v` → `District` → `Region × Rural` → `Region` → nation.
  - **Recommend (a)** (it was (b) before V0). V0 (§5.6, finding 3): coverage is identical by construction, and accuracy is indistinguishable (61.6 step-weighted for both), Mali included, where (a) degrades to `v` → Region → nation. So choose on simplicity: (a) is today's `_valuation_geo`, with no `Rural`, no separate geo frame and no §4.15 hazard. **Blocks**: whether `_valuation_geo` changes at all.
- **R4. Pass and component keys.**
  - (a) omit them. The `v` rung separates both by construction; coarser rungs pool.
  - (b) add a `(t, v)` pass column to `cluster_features` and derive the BF 2021-22 component from the `CS_` prefix. The wave `data_info.yml` edit re-warms those six waves.
  - (c) serve `vague` in `food_acquired`, an `ehcvm.py` edit that re-warms 8 countries.
  - **Recommend (a).** V0 (§5.6, finding 4): dropping the pass adds 2,160 bills but costs 0.9 pt on the shared tests (Niger 2021-22: 2.3 pt), and its added fills score 42.6%. Dropping the component adds 384 bills and 0.2 pt. (b) is the follow-up if the maintainer prices that 0.9 pt above a six-wave re-warm. **Blocks**: keys.
- **R5. Scope.**
  - Generic: any country with purchased gaps, with the accuracy claim stated as EHCVM-only.
  - An EHCVM-only gate.
  - **Recommend generic**, with V4 coverage reported per country. **Blocks**: gate and docs.
- **R6. Which gaps.**
  - (i) Zero amounts: the library already treats 0 as unreported (`:3713`), but the research excluded `reported_zero`.
  - (ii) **RULED 2026-12-17 (maintainer): "Okay to revisit Niger ruling."** These are Niger 2018-19's 2,787 never-revalued and 2,872 failed local-median rows.
    - The opt-in rung **may** value them.
    - The default is unchanged: without the opt-in they stay NA, exactly as "Only previously valued" leaves them.
    - Report and test the rows the rung fills as a **separate category** from the other gaps. The rung is generic (R5), so do not name Niger's keys in it. Instead, report recipients and fills by the `Derivation` keys the recipient rows carry (`purchase_gaps_by_key`, `filled_by_key`), in `valuation_sources` and in `after_valuation`. Niger's split then falls out:
      - `flagged-purchase-local-median` marks the failed rows;
      - `computed-last-purchase-quantity` without it marks the never-revalued rows.
    - Add a cache-gated test that counts each category, checks the default leaves them NA, and checks that no row carrying the local-median key donates.
    - The donor exclusion still applies: `flagged-purchase-local-median` amounts never donate.
    - The research filled these rows: Niger 2018-19 `ladder` 2,813 bills against `stricter` 1,263 [research]. V0 measures them in §5.6.
  - (iii) The two BF #2054 rows.
  - (iv) The 2,449 "never" lines, invisible under D1.
  - **Recommend**: fill (i) and (iii) with separate counts; (ii) is ruled above. Disclose (iv) as a D1 limit. **Blocks**: the gap mask, for (i), (iii) and (iv).
- **R7. Donor classification.** Keep a module-level map from `food_acquired` Derivation key (touching `Expenditure`) to {`own-evidence`, `estimated-from-others`}, with a drift test that fails on any unclassified key.
  - Classified now:
    - every `*::food_acquired::7day-purchase-at-last-purchase-unit-value` → own-evidence (§4.10);
    - `Niger::food_acquired::flagged-purchase-local-median` → estimated-from-others;
    - `Niger::food_acquired::computed-last-purchase-quantity` → excluded, conservatively. Under "Only previously valued", no positive amount carries it without the local-median key, so the exclusion costs nothing; it marks a suspect lot.
  - BF and Mali carry no other `Expenditure` key (`nsu-national-unit-weight` is `Quantity_kg`; `rice-ration-block-withheld` is `Quantity`, rows 0).
  - Left to the drift test: Nigeria `w4/w5-last-purchase-30d`, GhanaLSS `12b-fortnight` / `8h-farmgate`, and the CotedIvoire / Togo / GB keys.
  - **Blocks**: donor mask.
- **R8. Existing rungs.** `median_price` and `own_price` still use Niger's local-median amounts as donors (5,195 of 17,468 non-purchases touched, [issue:2084]). Excluding them only in the new rung is inconsistent. #2084 asked to keep the current defaults and add an opt-in comparison.
  - **Recommend**: leave the existing rungs unchanged, document the inconsistency, and decide under #2084.
  - **Blocks**: nothing here.
- **R9. Registration form.**
  - (a) the framework entry `::food_expenditures::purchase-gap-median`, attached only on calls that ran the rung, with a process-ledger `inputs`;
  - (b) one entry per country;
  - (c) `ValuationSource` only, the own_price/median_price precedent. This conflicts with the ruling.
  - **Recommend (a).** Sub-question: on a legacy-served `food_expenditures`, `_finalize_result` will list the entry at `rows: 0` (§5.1). Accept that (recommended; it is an honest zero), or filter it out there.
  - **Per-row rung on the served table.** The issue asks for "the serving rung per row". `food_expenditures` aggregates to `(t, i, j, s)` and has no `ValuationSource`. The options:
    - (d1) meet it at the acquisition grain: `food_acquired_valued`'s `ValuationSource`, plus the `inputs` ledger's `level` (recommended; no schema change);
    - (d2) add a provenance column to `food_expenditures` that unions the rungs of the rows summed. This changes every call's columns, and with `Derivation`-style union it is a second carrier.
  - **Blocks**: disclosure.
- **R10. Name and shape.**
  - The rung name in `valuation=` with a per-rung basis rule (recommended);
  - a separate kwarg such as `fill_purchase_gaps=`. That touches the generated signature (`country.py:11243`), the gate, `doc_parts`, `KWARG_GRID` and `_gate_refusal`, and it would not be "a rung".
  - Spelling: `'purchase_gap_median'` (recommended) or `'gap_median'`.
  - **Blocks**: API.

---
### Phase 3 — verification (2026-12-17)

Branch `feature/2147-purchase-gap-valuation`, base `c7ea2da23`. The validation scripts, the probe results and the summary are in `slurm_logs/gh2147_purchase_gap/`; the raw outputs are in `/global/scratch/users/ligon/tmp/sue-compute/out/sue2147-val/`.

**Symbols against §4.**

| symbol | verdict |
|---|---|
| `food_acquired_valued` (gap branch), `_purchase_gap_rung` | OK (§4.1–4.6, §4.8, §4.11). The pool is fixed from the input, so a filled amount never donates (`test_a_filled_amount_never_donates`). Support counts distinct `i` and leaves out the recipient's own household (`self_excluded`: Niger 46 rows). |
| `_purchase_gap_ladder` | REINVENTION, partial and deliberate (§5.1a). It repeats `_median_price_rung`'s `(t, v)` join and its null checks, so the tested median path cannot move. `median_price_valuation` is not reused because its threshold counts rows and its national median is an unconditional fallback, which R2 rules out. |
| `_purchase_gap_donor_class`, `PURCHASE_GAP_DONOR_CLASSES` | OK (§4.10, R7). The #876 key donates; the drift test fails on an unclassified `Expenditure` key. |
| ladder geography | OK (§4.15). R3 chose ladder (a), so the gap rung reads the frame `_valuation_geo` already returns. No `Rural`, and the §4.15 hazard does not arise. |
| `purchase_gap_inputs` | OK (§4.16). `id_converted` is set and `i` stays out of the index; `test_inputs_do_not_walk_a_chained_id` uses Burkina's chained id 4065. |
| `_check_table_kwargs`, `_gate_refusal`, `KWARG_GRID` | OK (§2). The three are changed together. |
| `_settle_purchase_gap_derivation`, `_settle_purchase_gap_slice` | CONTRADICTION of §5.1, found and fixed. §5.1 said the derived path attaches no derivations; it does, so every call listed the entry at `rows: 0`. The first settle then removed `food_acquired`'s carried summary too: V5 at `9fac0c811` found `attrs['derivations']` missing on 61 of 189 default and existing-rung calls, in the 13 countries whose `food_acquired` carries keys, with every frame equal. `d2b16b14b` captures the summary before the finalize and restores it. |
| `food_expenditures_from_acquired`, `Filled_*` | OK (§4.14 and the R9 amendment). Only `food_expenditures` changes, and only on calls that ran the rung. |
| §5.4 order invariance | CONTRADICTION of the test plan, not of the code. `own_price` against `median_price` is precedence within the non-purchase class, so a row both can value differs by order. The test pins the gap rung's position only. |

**Cache (V1).** The stash-probe covered every country: 547 `_table_cache_hash`, 2,280 `Wave._input_hash`, 44 `build_transforms_fingerprint` and 38 `framework_imports_fingerprint` values; 44 are `None` on both sides. Base `c7ea2da23` against `08fe6743b`, `9fac0c811` and `d2b16b14b`: **0 moved**. That includes the `data_info.yml` columns and the `derivations.yml` entry. Positive control, a no-op statement in `_unit_sentinel_mask`: 3/38, 72/547 and 483/2,280, exactly Ethiopia, GhanaLSS and Uganda. Negative control, a no-op in `food_acquired_valued`: 0. Base and head ran on one warm data root, which is valid because no hash differs.

**V5, parity.** Base `c7ea2da23` against `d2b16b14b`, on one warm root, over 21 countries. The calls are `food_acquired`, `food_prices`, `food_quantities`, and `food_expenditures` by default, with `basis='total'`, `median_price`, `('own_price', 'median_price')`, `period='week'` and `labels='Aggregate'`. **189 call pairs ran on both sides, and 0 differ, in frame or in canonicalised `attrs`.** The calls that raise do so on both sides: `labels='Aggregate'` where no Aggregate column exists, and `period='week'` in Nigeria, Cambodia, GhanaLSS, GhanaSPS and EthiopiaRHS. Coverage at `d2b16b14b` equals coverage at `9fac0c811` in every country.

**`Feature`, the period degrade and `numeraire=`** (head `a641ec2a6`, whose library code is `d2b16b14b`, against base, on one warm root; `feature_numeraire_results.txt`).
- Five default calls are frame- and `attrs`-equal to base:
  - `Feature` on Burkina Faso, Mali and Niger;
  - the same with `numeraire='FX'`;
  - `Feature` on Mali and Niger with `period='week'`;
  - `Feature` on Nigeria, GhanaSPS, EthiopiaRHS and Malawi with `period='week'`, which takes the wave-grain degrade. Nigeria keeps 6 of 10 waves, and GhanaSPS and EthiopiaRHS drop out;
  - `Country('Mali')` with `numeraire='FX'`.
- With the rung, each call reconciles: fills plus the unfilled part equal the default `Expenditure` within 2.3e-13, with no base row missing.
- Under `numeraire='FX'`, each Mali fill carries its row's `Expenditure` factor to 3.1e-16.
- In the degrade, each fill carries its row's period factor exactly. The entry's `rows` count only the waves served: Nigeria 1,277, all of them in convertible waves.
- `feature_check_9fac0c811.json` is the first run, before the attrs fix.

**V2, the six EHCVM rounds against V0's S_a with the full donor pool.**

| | API gaps | API filled | V0 served | API amount | V0 amount | API bills completed | V0 bills |
|---|---:|---:|---:|---:|---:|---:|---:|
| BF 2018-19 | 13,852 | 13,595 | 13,544 | 8,936,723 | 8,891,762 | 4,381 | 4,313 |
| BF 2021-22 | 23,396 | 22,542 | 22,473 | 20,592,388 | 20,407,557 | 6,463 | 6,345 |
| ML 2018-19 | 22,216 | 21,862 | 21,572 | 22,467,251 | 21,501,775 | 4,680 | 4,359 |
| ML 2021-22 | 13,280 | 13,019 | 12,944 | 14,361,141 | 14,439,353 | 3,883 | 3,763 |
| NE 2018-19 | 25,908 | 23,039 | 22,765 | 24,678,122 | 23,777,813 | 3,371 | 3,244 |
| NE 2021-22 | 18,383 | 18,191 | 18,054 | 20,330,972 | 19,678,372 | 5,045 | 4,913 |
| total | 117,035 | 112,248 | 111,352 | 111,366,597 | 108,696,633 | 27,823 | 26,937 |

- The API fills 896 more lines (+0.8%) and 2.67M FCFA more (+2.5%), and completes 886 more bills (+3.3%). **The difference was not attributed row by row.** Expected sources (§4.12):
  - **Recipients.** V0 can estimate only a gap with a research package (`requests()` keeps `absent.u.notna()`), and `package()` drops units 103/104/122/140/141 and sized kg/L. The API fills such gaps. V0 did not record how many there are. (V0's `gap_lines − candidates`, 2,527 lines, is something else: zero amounts, `never` lines, cut changes and the BF #2054 rows.) The two gap sets also differ slightly: API 117,035 against V0's 117,289 `gap_lines`.
  - **Prices.** The API's `j` is the harmonized label, whose folds pool more donors. Its donors are every served purchase priced in the served `u`, not only lots with a research package. Mali 2021-22 shows prices move too: the API fills more lines there (13,019 against 12,944) for a smaller amount (14.36M against 14.44M FCFA).
- Fills by rung, API against V0's candidate lines: `v` 26,433 / 25,350; District 38,275 / 37,634; Region 32,645 / 31,582; national 14,895 / 14,474.
- Niger 2018-19, R6(ii): 2,451 of the 2,787 never-revalued rows are filled (V0: 2,330). 2,165 of the 2,872 failed-local-median rows are filled, all at the national rung (V0: 2,107). 9,355 rows carrying the local-median key are kept out of the donors.
- BF #2054, R6(iii): both 9,999 bills are filled at District: one household's Riz local at 4,050 and another's Riz importé at 2,640 (household ids withheld).
- The older rounds are filled too, with no V0 to compare: BF 2014 242 of 281 gaps; ML 2014-15 1,518 of 1,548; NE 2011-12 80 of 88; NE 2014-15 50 of 51.

**V4, the other countries** (`basis='purchased'`; gaps / filled / national; amount in local currency):

| country | gaps | filled | national | amount |
|---|---:|---:|---:|---:|
| Senegal | 75,275 | 65,927 | 9,215 | 83,352,316 |
| CotedIvoire | 73,478 | 71,520 | 17,811 | 49,418,983 |
| Benin | 30,815 | 29,930 | 3,837 | 18,623,341 |
| Togo | 29,405 | 28,421 | 2,217 | 14,769,977 |
| Guinea-Bissau | 27,673 | 26,707 | 3,442 | 31,253,905 |
| Panama | 3,129 | 3,105 | 1,085 | 14,890 |
| GhanaSPS | 1,836 | 1,686 | 843 | 118,011 |
| Nigeria | 1,334 | 1,277 | 56 | 1,538,615 |
| Malawi | 993 | 930 | 26 | 26,928,932 |
| Ethiopia | 879 | 796 | 22 | 51,283 |
| Tanzania | 134 | 131 | 12 | 395,796 |
| EthiopiaRHS | 53 | 30 | 8 | 198 |
| Uganda | 17 | 13 | 1 | 107,087,325 |
| GhanaLSS | 4 | 3 | 0 | 32 |

Cambodia, Guatemala and Serbia have no purchased gaps. Peru raises "no configured wave source" on every call, at base too. GhanaSPS and Panama have no District or Region, so their ladder is `v` → national. On every country the `Filled_*` columns plus the unfilled part reconcile to `Expenditure` within 4.5e-13, no base row is missing, and dropping `Filled_national` equals a Region-stopped run exactly. `Feature` (Burkina Faso, Mali, Niger) reconciles within 2.3e-13 under the default period and `period='week'`. It keeps `after_valuation` per country and lists the entry with the rows filled.

**Finding: the rung prices the quantity as recorded.** Site Q flags a fill's quantity in seven countries. Overlap of the fills with Site Q's `food_acquired` `Quantity` offenders, keyed on `(t, i, j, u)`:

| country | fills flagged | amount flagged |
|---|---:|---:|
| Uganda | 2 of 13 | 107.0M of 107.1M UGX (99.9%): 10,000 kg of pork (100M) and 7,000 soda bottles (7M) |
| Malawi | 7 of 930 | 26.07M of 26.93M MWK (96.8%): 6,000 kg of rice (12M) |
| Nigeria | 6 of 1,277 | 0.84M of 1.54M NGN (54.7%) |
| Mali | 8 of 36,399 | 6.25M of 50.5M FCFA (12.4%), all in 2014-15 |
| GhanaSPS | 1 of 1,686 | 6,993 of 118,011 (5.9%) |
| Ethiopia | 2 of 796 | 1,003 of 51,283 (2.0%) |
| Burkina Faso | 2 of 36,379 | 227,500 of 30.0M FCFA (0.8%) |

No fill in the six EHCVM rounds of V2 is flagged (Burkina's two are in 2014, Mali's eight in 2014-15). Niger, Senegal, Tanzania, Togo, Benin, CotedIvoire, Guinea-Bissau and EthiopiaRHS have none; Panama and GhanaLSS were not checked. ~~No filter was added.~~ The maintainer ruled R11 (b) on 2026-12-17; see §6 and "R11 as built" below.

**This table is keyed on `(t, i, j, u)` and over-counts Nigeria by two fills.** A purchased row shares that key with a produced row of the same household, food and unit; where the produced row is the offender, the key match counts the purchase too. Nigeria 2011Q1: a 1.5 kg bread purchase (filled NGN 360) beside 360 kg of bread produced, and a 1.9 kg snail purchase (NGN 1,425) beside 500 kg of snails produced (`slurm_logs/gh2147_purchase_gap/r11_nigeria.txt`). The row-level figure is 4 fills and NGN 840,500, not 6 and 842,285. On Nigeria's full frame the row mask names the same 94 offenders as the read-time audit.

**R11 as built (`cf13ccfb5`; docs `92adc6612`; the docstring and wording fixes after it change no code).** Validation at `cf13ccfb5` (`validate.py --tag head3`, step `sue2147-h5`; the `head3` directory of the earlier `d2b16b14b` run was overwritten, and its results stand as recorded above), compared per country with `head2` (`9fac0c811`, before R11) by `r11_summary.py`:

| country | gaps withheld | of which a rung would price | fills before → after | amount withheld | share of the amount before |
|---|---:|---:|---:|---:|---:|
| Uganda | 2 | 2 (Region) | 13 → 11 | 107,000,000 UGX | 99.9% |
| Malawi | 7 | 7 (v 4, District, Region, national) | 930 → 923 | 26,067,083 MWK | 96.8% |
| Nigeria | 4 | 4 | 1,277 → 1,273 | 840,500 NGN | 54.6% |
| Panama | 2 | 2 (v, national) | 3,105 → 3,103 | 6,600 | 44.3% |
| Mali | 8 | 8 (Region 7, national), all 2014-15 | 36,399 → 36,391 | 6,253,052 FCFA | 12.4% |
| GhanaSPS | 1 | 1 | 1,686 → 1,685 | 6,993 | 5.9% |
| Ethiopia | 7 | 2 | 796 → 794 | 1,003 ETB | 2.0% |
| Burkina Faso | 2 | 2, both 2014 | 36,379 → 36,377 | 227,500 FCFA | 0.8% |

Benin, CotedIvoire, EthiopiaRHS, GhanaLSS, Guinea-Bissau, Niger, Senegal, Tanzania and Togo withhold nothing; Cambodia, Guatemala and Serbia have no purchased gaps; Peru fails at base too. The Phase 3 table reconciles except for Nigeria (6 → 4, the key-match over-count above); Panama and GhanaLSS, unchecked there, give 2 and 0. V5 at `cf13ccfb5`: 189 default and existing-rung call pairs over 21 countries, 0 differ from base in frame or attrs. Every gap call still reconciles (`Filled_*` plus the unfilled part equal `Expenditure` within 4.5e-13), and dropping `Filled_national` still equals a Region-stopped run.

In every country the fills R11 removes are exactly the withheld gaps a rung would have priced, and their amounts reconcile with `quantity_implausibly_high['amount']` (the `check` column). Withheld rows can outnumber the lost fills: Ethiopia withholds 7 gaps, of which a rung would have priced 2. The six EHCVM rounds are unchanged: their fills by rung are V2's, 26,433 / 38,275 / 32,645 / 14,895 (also seen in V3's full-donor runs). The other EHCVM rounds lose Burkina Faso 2014's 2 fills and Mali 2014-15's 8, as the table above predicted.

**V3: holdout accuracy through the API** (`v3_holdout.py`, step `sue2147-v3` at `cf13ccfb5`; results in `slurm_logs/gh2147_purchase_gap/v3/` and `v3_results.txt`). "Through the API" means each round's served `Country(c).food_acquired(waves=[w])`, `Country._valuation_geo`, and the library's own `food_acquired_valued(..., 'purchase_gap_median')`. The tests are the rows the rung uses as donors (`_purchase_gap_donors` on the paid, measurable purchases), so Niger's estimated amounts are never tested. Households are shuffled (seed 20261217) and split into five folds within `v`. For each fold, its donor amounts are blanked, which also removes its households from every donor cell, and the rung runs; each blanked row the rung prices is scored against its own `Expenditure / Quantity` at x1.25, by the rung that served it.

| rung | V3 (API) | V0 S_a | V3 tests |
|---|---:|---:|---:|
| `v` | 75.7% | 75.1% | 232,204 |
| `District` | 64.4% | 64.1% | 199,628 (Burkina Faso and Niger) |
| `Region` | 58.3% | 57.2% | 139,119 |
| national | 45.0% | 45.2% | 23,324 |
| all, unweighted | 66.6% | 65.5% | 594,275 of 597,339 |
| weighted by the rungs of the real fills | 63.5% | 61.6% | |
| weighted by rung and package of the real fills | 66.9% | 65.5% | |
| weighted by package of the real fills | 68.4% | 67.4% | |

The weights are the 112,248 fills of the six rounds, by rung (23.5% / 34.1% / 29.1% / 13.3%), with each round's rates. Per round the overall rate runs from 62.0% (Burkina Faso 2021-22) to 71.9% (Niger 2018-19). 3,064 tests got no price: 3,063 because no rung reached three other households once a fifth was held out, and 1 withheld by R11. Two limits: the folds are not V0's (V0 folded lots within component, vague and grappe and tested only recent, unsuspect lots with a research package), and holding out a fifth of the households thins every cell more than production's leave-one-household-out, so a test can be served at a coarser rung than production would serve it (not measured). The docs now state V3's rates (76 / 64 / 58 / 45%) instead of V0's.

**Tests.** Synthetic: `tests/test_purchase_gap_valuation.py`, 57 passed, 2 skipped, 1 strict xfail (#2038 `''`); with R11, 67 passed (`TestQuantityRule`: the mask equals the audit's offenders; an offender in a judged cell is left NA and counted with its would-be amount; a non-offender in the same cell is filled; a flagged row with an amount still donates [superseded at `e97b6a537`: a flagged row no longer donates, `test_a_flagged_purchase_never_donates`]; a cell under 30 positive rows is not judged; the unit rule comes first; `food_expenditures` leaves the offender out; a wave subset is still a slice; existing rungs carry no new column; `after_valuation` counts it). Site Q's own suites (`test_quantity_screen`, `test_gh1493_near_zero_screen`, `test_gh1482_1485_quantity_diagnostics`, `test_gh1739_purchase_quantity_audit`, `test_gh1744_feature_audit_site_q`, `test_gh1825_site_q_strict_audit`) and `test_build_transform_hash`: 198 passed after the refactor. Cache-gated on the node at `92adc6612` (step `sue2147-h6t`): 22 passed, adding `TestQuantityRuleDelivered` (restructured at `5a62a0f9d`, see the merge block below; at `92adc6612`: the six EHCVM rounds keep V2's rows and amounts and withhold nothing; in Burkina Faso, Mali, Niger, Uganda and Malawi the fills lost are exactly the withheld gaps, every other fill unchanged; Uganda 2 / 107,000,000 and Malawi 7 / 26,067,083).

**Cache cost of R11, measured** (`hash_probe_results.txt`, probe at `cf13ccfb5` and at `92adc6612`): base `c7ea2da23` → head moves 0 of 547 `_table_cache_hash`, 0 of 2,280 `Wave._input_hash`, 0 of 44 `build_transforms_fingerprint`, 0 of 38 `framework_imports_fingerprint` (44 `None` on both sides). Controls built from each head: a no-op in `_unit_sentinel_mask` moves 3 / 72 / 483 (Ethiopia, GhanaLSS, Uganda), a no-op in `food_acquired_valued` moves 0, and a no-op in `quantity_audit._tail_verdict`, the new coupling, moves 0. `_screen_cells`, `_tail_verdict` and `implausible_quantities` are reached only from read-path code: `audit_quantities` (already in `_EXCLUDED_CALLABLES`) and `food_acquired_valued` (in no fingerprint), so `_build_registry.py` is unchanged.

Before R11, the neighbouring suites run were `test_own_production_valuation`, `test_median_price_valuation`, `test_food_expenditure_coverage`, `test_gh1911`, `test_gh1906`, `test_derivations`, `test_currency`, `test_feature_attrs_carriers` and `test_feature`. Cache-gated on the node at `d2b16b14b`: 9 passed, covering the six rounds, Niger's donor exclusion and categories, and BF #2054.

**R11 in both tails, the flagged-donor exclusion, and the merge of development (2026-12-18).** The scrum master's two decisions (§6) were built in `e97b6a537`; GitHub `development` (`256224438`, PRs #2127 and #2148) was merged in `c6de07252`.

*Effect on the six EHCVM rounds, isolated before the merge* (`ehcvm_effect.py` and V3 at `e97b6a537`, against V2 and V3 at `cf13ccfb5`):
- Site Q flags 1 donor row in the six rounds (Mali 2018-19, upper tail). Excluding it moves nothing: fills by rung, amount and bills completed are identical in Mali 2018-19, and so is V3.
- The lower tail withholds 2 gaps, both in Burkina Faso 2021-22 at the District rung (FCFA 7.00 in all): fills 22,542 → 22,540, District 12,792 → 12,790, amount 20,592,388 → 20,592,381, bills completed 6,463 → 6,462. That is 0.009 point of the round's 23,396 gaps and 0.014 point of its 7,250 partial bills. The other five rounds are unchanged.
- V3 is identical to `cf13ccfb5`'s round by round: 75.7 / 64.4 / 58.3 / 45.0%. Nothing moves by 0.5 point.

*After the merge* (`validate.py --tag head4` at `c6de07252`, step `sue2147-h7`; `r11_both_tails_c6de07252.txt`, `summary_c6de07252.txt`): since issue 1965 (#2148), a unit-spelling change in Burkina Faso 2021-22, 7 fewer rows of that round are gaps and 15 more gaps are served at the national rung (national 3,393 → 3,408). These are aggregates; whether the 15 are served by the 7 newly valued rows or by cells the respelled units merged was not measured, and the message of `5a62a0f9d` states the first as fact. Gaps 23,396 → 23,389, fills 22,540 → 22,555, amount 20,592,381 → 20,704,006, bills completed 6,462 → 6,482. The other five rounds are as in V2. V3 at the merge (`v3c`) rounds to the same four figures (national 45.0% on 23,330 tests). The six rounds now fill 112,261 of 117,028 gaps (FCFA 111,478,215) and complete 27,842 bills.

Gaps withheld per tail, and the flagged donors, by country at the merge:

| country | upper tail: gaps (priceable) | would-be amount | lower tail: gaps (priceable) | would-be amount | flagged donors excluded |
|---|---:|---:|---:|---:|---:|
| Uganda | 2 (2) | 107,000,000 | 0 | | 7 |
| Malawi | 7 (7) | 26,067,083 | 0 | | 508 |
| Mali | 8 (8), 2014-15 | 6,253,052 | 0 | | 31 |
| Nigeria | 4 (4) | 840,500 | 8 (8) | 5.40 | 128 |
| Burkina Faso | 2 (2), 2014 | 227,500 | 2 (2), 2021-22 | 7.00 | 1 |
| GhanaSPS | 1 (1) | 6,993 | 0 | | 18 |
| Panama | 2 (2) | 6,600 | 0 | | 66 |
| Ethiopia | 7 (2) | 51,000 | 1 (0) | | 124 |
| Senegal | 0 | | 1 (1) | 1.50 | 0 |
| Togo | 0 | | 1 (0) | | 1 |
| Niger | 0 | | 0 | | 203 (none in 2018-19 or 2021-22) |
| Tanzania | 0 | | 0 | | 181 |
| GhanaLSS | 0 | | 0 | | 206 |
| Guatemala, Cambodia | 0 | | 0 | | 72, 17 (no purchased gaps) |

Benin, CotedIvoire, EthiopiaRHS, Guinea-Bissau and Serbia withhold nothing and exclude no donor. The 11 priceable lower-tail gaps are the 11 fills predicted at `cf13ccfb5` (Nigeria 8, Burkina Faso 2, Senegal 1). The flagged-donor exclusion changes some filled amounts outside the six rounds, and no fill count: Ethiopia 50,280 → 50,447, Malawi 861,849 → 862,568, Mali 2014-15 7,433,200 → 7,433,433, Niger 2011-12 624,085 → 623,562, Nigeria 698,115 → 698,189 (with its 8 lower-tail fills, NGN 5.40, gone), Tanzania 395,796 → 395,881, GhanaSPS 111,018 → 111,021. It also changes the would-be amount of Ethiopia's 2 priceable upper-tail gaps, 1,003 → 51,000: without its flagged donor, one gap's cluster cell falls below three households and the gap would be priced at District (levels v 1, District 1 → District 2). One Ethiopian fill moves from the cluster to District the same way (v 417 → 416, District 307 → 308).

Parity at the merge (V5; `validate.py --tag base2` at development `256224438`, step `sue2147-b5`, against `head4`; `summary_c6de07252_vs_base2.txt`): 189 call pairs (nine call forms: `food_acquired`, `food_expenditures` by default, with `basis='total'`, with `median_price`, with `own_price` and `median_price`, with `period='week'`, with `labels='Aggregate'`, `food_prices` and `food_quantities`; 21 countries), 0 differ. 159 pairs compare frames and attrs; 30 compare an error that both sides raise (Peru's nine, which has no `food_acquired`, and `labels='Aggregate'` or `period='week'` where a country has no such column or recall window). Parity ran at `c6de07252`; the later commits change only docstrings, comments, the API help text and the registry entry's text in `lsms_library/` (`git diff --stat c6de07252..HEAD -- lsms_library`).

Cache at the merge (stash-probe, `hash_probe_results.txt`): development `256224438` → `c6de07252`, → `5a62a0f9d` and → `b1224ee18` move 0 of 547 / 2,280 / 44 / 38 (44 `None` on both sides); controls from `c6de07252`: `_unit_sentinel_mask` no-op 3 / 72 / 483, `food_acquired_valued` no-op 0, `_tail_verdict` no-op 0.

Tests at `5a62a0f9d`: 1,055 passed, 2 skipped, 1 xfailed over 21 files (the purchase-gap file, the valuation and coverage suites, Site Q's six suites, `test_build_transform_hash`, and development's `test_food_audit_last_purchase`, `test_ehcvm_7day` and `test_issue1965_burkina_unit_spelling`). Cache-gated, on the node at `5a62a0f9d` (step `sue2147-h8t`, warm shared root): 27 passed, none skipped. `TestQuantityRuleDelivered` now runs three passes per country (as built, recipients only, no rule) and adds `test_no_flagged_row_donates`; `EHCVM_FILLS` pins the merged figures.

**Proposed R11 (for the maintainer); ruled (b), see §6.** A gap whose quantity Site Q flags:
- (a) is filled as now, and disclosed only through the docs;
- (b) is left NA and counted, beside the unit rule's `purchase_gaps_without_unit`. Site Q still never changes a served value; the rung declines to price an impossible quantity;
- (c) is filled, but its amount goes to a separate column.

I recommend (b). It removes 99.9% of Uganda's filled amount and 96.8% of Malawi's, and no fill in the six EHCVM rounds. The cost is that the rung then depends on Site Q's tolerance (100 times the cell's p90), which `quantity_audit.py` states is a chosen tolerance, not a discovered boundary.

Sue

### Phase 4 — review round 1 (2026-12-18)

The independent review of PR #2154 (head `2dd043490`) asked for changes; the coordinator's rulings are in §6. Commits: `3d814ad7b` (the fixes), `6af6ee491` (the District citations; a Tanzania `CONTENTS.org` entry), `69648c7b0` (a test fix; its `lsms_library/` is byte-identical to `6af6ee491`, and it is the measured SHA), `3ce399dd5` (two development tests stubbed `_valuation_geo` with the old signature), `77bcf6d3d` (this ledger and the docs, part 1), `5f921718e` (the median_price key test made to discriminate, below), `188c5c7cf`, `0f06f1f2a`, `06deba669` (this block and the PR body), `5f4f68a28` (household ids withheld from the logs, below), `cbed0921e` (the Mbozi wording), `6634c8248` and `afd517d1d` (cold reruns, the make backend, the probe at `cbed0921e`, the local skips), then this line. The head's `lsms_library/` differs from the measured `69648c7b0` only in text: a `transformations.py` comment (the module's AST is identical), one assumption's text in `derivations.yml`, and `Tanzania/_/CONTENTS.org`. At the head, `tests/test_derivations.py` and `tests/test_api_discoverability.py` pass (51; the one cache-gated test, `TestDelivered`, not run), and `docs/guide/data-methods.md` regenerates unchanged. Scripts and summaries: `slurm_logs/gh2147_purchase_gap/review1/`; raw outputs under `/global/scratch/users/ligon/tmp/sue-compute/out/sue2147-r1*/`.

**What changed, by finding.**

| finding | as built | pinned by |
|---|---|---|
| 1, Ethiopia `District` | `transformations.PURCHASE_GAP_QUALIFIED_GEO = {'District': 'Region'}`; `_purchase_gap_ladder` keys the District step on `(Region, District)` where the frame has both columns (`_qualified_geo_tokens`); a cluster with a District and a null Region gets a unique token, so it falls through, and the ladder's missing-label warning counts it ("or a null 'Region', which qualifies it"). `median_price` is untouched. | `TestLadder::test_a_district_label_shared_across_regions_does_not_pool`, `…_null_region_leaves_the_district_step_to_fall_through`, `…_without_a_region_column_the_district_label_is_the_key`, `…_median_price_keeps_its_own_district_key` |
| 2, pooling | ledger §7 and the guide state R4 and its cost | – |
| 3, 0-row frames | `_finalize_result`'s derivations step is `country._attach_table_derivations`: it runs `derivations.attach`, then `_food_expenditure_coverage._unlist_purchase_gap_entry`, which takes the framework entry back out (restoring the record the frame carried before, or removing the key). Every route reaches it, the proven-empty one included; `_settle_purchase_gap_derivation` adds the entry back on calls that ran the rung. `derivations.py` is not edited for this. | `TestUnlisting` (4), `TestCountryPath::test_a_call_without_the_rung_does_not_list_the_entry`, `…::test_finalize_result_uses_the_derivations_step`, cache-gated `test_a_wave_with_no_rows_does_not_list_the_entry[Mali-2017-18, EthiopiaRHS-2009]` (default, `basis='total'`, an `assume_cache_fresh=True` Country) |
| 4, warning | `_valuation_geo(waves, rungs=None)`; the derived path passes the call's `valuation`. A call naming `purchase_gap_median` is told the rung has no unconditional fallback (and, if `median_price` is named too, that `median_price` keeps one); other calls get the old text byte for byte. The broad `except` stays (coordinator). | `TestDegradedLadder::test_the_wording_is_unchanged_without_the_gap_rung[None, own_price, median_price, both]` (the exact old strings), `…::test_a_gap_call_is_not_promised_an_unconditional_fallback` |
| 5, guide totals | updated to the figures below | – |
| 6, tests | `TestCellKeys` (only purchases donate; the cell is keyed on `u`; a null `v`, a null `j` never pools), `TestComposition::test_a_filled_amount_never_donates` rewritten (a fill at `v` would move a District median from 14 to 13), `TestCountryPath::test_period_rescales_the_fills_with_expenditure`. The ruling's "blank `v` or `j`" is tested as a null one: an empty-string label is not nulled and still pools, which is GH #2038 (the strict xfail `test_a_blank_geography_does_not_pool`, for a geography column), not fixed here | the mutation run below |
| 7, minor | `purchase_gap_inputs(wave=None)` **filters** by wave (chosen over refusing; `derivations.call_inputs` now calls an all-waves entry's callable bare when its `wave` has a default — the only such entry in the registry is this one: 165 entries have inputs, 5 are all-waves, and in the other four `wave` has no default); the three skip-on-any-exception handlers now skip only `FileNotFoundError`, and the rung runs outside every `try`; the floor comment no longer says the inputs allow re-deriving the floor | `TestRegistry::test_inputs_filter_by_wave` |

**Mutation run** (`review1/mutate.py`, one mutant at a time on an archive of `69648c7b0`, synthetic tests only): 14 mutants, each killed by the test named for its rule, and a no-op control, which survives. A 15th, added in a self-review and run at `5f921718e`, applies the qualified key inside `_median_price_rung`: `test_median_price_keeps_its_own_district_key` did NOT kill it at `69648c7b0` (median_price's unconditional national fallback gave the same price), and kills it once a Region-local donor at another price is added.

| mutant | killed by |
|---|---|
| any valued row donates (not only purchases) | `test_only_purchases_donate` |
| `u` dropped from the cell key | `test_the_cell_is_keyed_on_the_unit` |
| a null `v` / a null `j` pools as a label | `test_a_null_cluster_never_pools` / `test_a_null_item_never_pools` |
| a fill donates at the next step | `test_a_filled_amount_never_donates` |
| District keyed on the bare label | the two District `TestLadder` tests |
| a null Region still keys the District | `test_a_null_region_leaves_the_district_step_to_fall_through` |
| `period=` does not rescale `Filled_*` | `test_period_rescales_the_fills_with_expenditure` |
| the unlisting removed | `test_a_call_without_the_rung_does_not_list_the_entry` (and, cache-gated on the node, both `test_a_wave_with_no_rows_does_not_list_the_entry` cases) |
| the unlisting never restores a prior record | `TestUnlisting::test_an_entry_alone_restores_the_prior_record` |
| `wave=` ignored by the inputs / `call_inputs` never calls bare | `test_inputs_filter_by_wave` |
| the gap wording reverted / used for every call | 3 / 4 `TestDegradedLadder` tests |
| `median_price` keyed on `(Region, District)` | `test_median_price_keeps_its_own_district_key` (from `5f921718e`) |

**District, measured** (`review1/district_arms.py` at `69648c7b0`: the as-built ladder against `PURCHASE_GAP_QUALIFIED_GEO = {}` on the same served frame, per country; counts only, `district_arms_69648c7b0.json`):

| country | `(t, District)` labels | in more than one Region | fills that differ | v / District / Region / national, qualified | bare label |
|---|---:|---:|---:|---|---|
| Ethiopia | 119 | 95 | 235 (all in a multi-Region label's cell) | 416 / 211 / 122 / 45 | 416 / 308 / 48 / 22 |
| Tanzania | 796 | 1 (2020-21 `Mbozi`) | 0 | 65 / 30 / 24 / 12 | the same |
| Malawi, Nigeria, Uganda, Niger, Burkina Faso | 184, 370, 785, 183, 134 | 0 | 0 | unchanged | |
| Mali | no District | | 0 | | |

- Ethiopia: the 235 fills split 138 District → District (another cell), 74 District → Region, 23 District → national. Their amount goes from 20,629 to 15,504 birr; Ethiopia's filled amount from 50,447 to 45,322. The fill count (794) does not change. By wave (qualified / bare, District step): 2011-12 79 / 119, 2013-14 79 / 110, 2015-16 36 / 50, 2018-19 8 / 18, 2021-22 9 / 11. These are the review's 416 / 211 / 122 / 45 exactly.
- Tanzania does not move. The coordinator expected it to move by its one label; no fill differs between the two arms, because no Tanzania gap is filled in a `Mbozi` cluster under either key (`review1/tz_mbozi.py`, in the validation root: `Mbozi` clusters are 3, 3, 3, 2 in Mbeya in 2008-09 to 2014-15, and 2 in Mbeya plus 1 in Songwe in 2020-21; 0 of the 131 fills lie in any of them). That pattern reads as one district under two Region labels, not two places: Songwe Region was split from Mbeya in 2016 (`Tanzania/_/tanzania.py`, the note on region codes). So in Tanzania the Region rule SPLITS one district's 2020-21 cell, a cost at 0 fills today, where in Ethiopia it separates different places. Recorded in `Tanzania/_/CONTENTS.org`; the code comment, the registry text and AGENTS.md now say this instead of "Mbozi spans two Regions".
- The null-Region reading: only Uganda has clusters with a District and no Region (4), and no fill moves. It costs nothing measured today.

**Coverage at `69648c7b0`** (`validate.py --tag head10`, step `sue2147-r1val`, private root; `review1/coverage_69648c7b0.txt`, `summary_69648c7b0_vs_base2.txt`):
- All countries: 344,590 of 364,021 gaps filled, as at the merge (`c6de07252`, tag `head4`; the review found that its library differs from `2dd043490` only in comments, docstrings and registry text). Only Ethiopia's rows change (levels and amount, above).
- The six EHCVM rounds: 112,261 of 117,028 gaps, FCFA 111,478,215, 27,842 of 31,532 partial bills completed, 14,910 national fills — identical to the merge's, round by round (`ehcvm_totals.py` on `head4` and `head10`, no difference; `review1/ehcvm_totals_69648c7b0.txt`). No EHCVM number moves, so V3 is not re-run (75.7 / 64.4 / 58.3 / 45.0% stands).
- V5, common calls against development `256224438` (`base2`): 189 call pairs, 0 differ.

**Default parity** (the review's `parity_calls.py` and `empties.py`, base `256224438` against `69648c7b0`, cold private roots with L1 linked; `review1/par.sh`, `runner.sh`, `compare.py`, `empties_cmp.py`, `audit_jobs.py`; outputs `parity_compare_69648c7b0.txt`, `empties_compare_69648c7b0.txt`):
- 20 call forms on each of 12 countries (Burkina Faso, Ethiopia, EthiopiaRHS, GhanaSPS, Malawi, Mali, Niger, Nigeria, Panama, Senegal, Tanzania, Uganda): 240 pairs, 240 identical in frame, attrs (`derivations` included) and warnings; 14 of them raise the same error on both sides (8 `LabelUnavailableError`, no `Aggregate` column; 6 `PeriodUnavailableError`, no recall window). 24 pickle directories of 20.
- Ethiopia, Uganda and EthiopiaRHS ran in those 240 on roots the per-wave jobs had already built (`fe_default` 3 to 6 s), so they were not cold. Rerun in a fresh root per arm and country (`review1/cold.sh`, step `sue2147-r1cold`; `fe_default` 76 s, 42 to 52 s and 8 s): 60 pairs, 60 identical, 3 the same error on both sides (`parity_compare_cold3_69648c7b0.txt`).
- Per wave on Mali, Niger, Ethiopia, Uganda and EthiopiaRHS (each wave's default, `basis='total'`, the make backend and an `assume_cache_fresh=True` Country, plus `waves=[]`): 121 calls (`empties_errors_69648c7b0.txt` lists every error).
  - 99 return a frame, all identical, attrs included; 12 of them have 0 rows (Mali 2017-18 default, `total`, fresh; EthiopiaRHS 9). The review's finding 3 difference is gone.
  - 9 raise the same error on both sides: `waves=[]` in each country ("Could not materialize"), and the make backend for Mali 2017-18 and EthiopiaRHS's three waves.
  - 13 are the make backend on Ethiopia (5) and Uganda (8). It refuses the lane's linked L1 blob store on both sides ("unsafe linked Make input"), and the message names a different blob on each side; with the blob masked all 13 are identical (`empties_compare_masked_69648c7b0.txt`). Why the blob differs is inferred, not tested: the refusal names the first unsafe input of a set (`Country._make_build_root`, `for ref in source_paths`), and a set of paths iterates in a different order in each process. The review saw the same refusal on both sides.
  - So the make backend was not measured on Ethiopia, Uganda or EthiopiaRHS, in either arm.
- V5 against `base2` (`validate.py`, 21 countries): 189 call pairs, 0 differ; 30 raise the same error on both sides.
- How it ran. Every 1-CPU step I launched on the node was bound by Slurm to CPU 0 (and the 3- and 4-CPU steps to 0, 2, 4[, 6]), so the four first-round steps shared one CPU and ran about 4 times slower than the review's. A second step (`runner.sh`, three workers pinned to CPUs 2, 4 and 6) took the jobs they had not started; claim directories (`preclaim.sh`, and a guard at the top of `parity_calls.py` and `empties.py`) made each job run once. Each pair ran in roots of the same kind on both sides (`audit_jobs.py`): Nigeria, Niger, Mali, Panama, Malawi and Burkina Faso in first-round roots, the rest in second-round ones. Every job's log ends `exit 0`.

**Cache** (stash-probe, config-only, local; `review1/mktree.sh`, `diff.py`): development `256224438` → `69648c7b0` moves 0 of 547 `_table_cache_hash`, 0 of 2,280 `Wave._input_hash`, 0 of 44 `build_transforms_fingerprint`, 0 of 38 `framework_imports_fingerprint` (44 `None` on both sides). Positive control, a no-op in `df_data_grabber`: 547 / 2,250 / 44 / 11. A no-op in each of `_attach_table_derivations`, `_unlist_purchase_gap_entry`, `purchase_gap_inputs`, `derivations.call_inputs`, `_qualified_geo_tokens`, `_purchase_gap_ladder`, `_valuation_geo`, `_settle_purchase_gap_derivation` and `_purchase_gap_rung`: 0 / 0 / 0 / 0. `3ce399dd5` changes tests only. After `69648c7b0`, `lsms_library/` changes only in text: the Mbozi wording in a `transformations.py` comment, the registry text in `derivations.yml` and `Tanzania/_/CONTENTS.org`. Probed again at `cbed0921e`: 0 of 547, 0 of 2,280, 0 of 44, 0 of 38 against development and against `69648c7b0`; positive control 547 / 2,250 / 44 / 11.

**Tests.**
- Local, the 1,055 command (its globs match 23 files; "21 files" above was a miscount), at `3ce399dd5`: 1,078 passed, 2 skipped, 1 xfailed. At `69648c7b0` it found `test_gh1911_feature_gated_kwargs` stubbing `_valuation_geo` without `rungs=`; `3ce399dd5` fixes that stub and one in `test_gh1210_invalid_food_waves`.
- Node, synthetic, every test file that names the changed surface (232 files, `review1/suite.sh`, step `sue2147-r1sui`, at `3ce399dd5`): 7,846 passed, 9 skipped, 5 xfailed.
- Node, cache-gated, the whole purchase-gap file on a private copy of the warm root (`review1/tests.sh`, step `sue2147-r1tst`, at `3ce399dd5`): 29 passed, none skipped. With the unlisting removed (`_unlist_purchase_gap_entry` not called), the two 0-row tests fail (Mali 2017-18, EthiopiaRHS 2009).
- Household ids. Four were printed beside an item and an amount: Nigeria 2011Q1 (2, `r11_nigeria.txt`) and Burkina Faso #2054 (2, in four `summary_*.txt` files and in Phase 3 of this ledger). They are `<hh>` from `5f4f68a28`, the other fields kept, and `summarize_p3.py` and `r11_nigeria.py` no longer print `i`. They remain in history (first committed in `a641ec2a6` and `4a14223af`); no commit message carries them. A sweep of every token of 3 or more digits in the branch's added lines against every `i` in the validation root's parquets (20 countries) and the committed crosswalks found no other id beside survey answers: the matches are counts, amounts, line numbers and wave labels. Left as is: the Nigeria lines' cluster codes `v`; the test's Burkina ids 4065, 4026 and 4021, which come from the committed `updated_ids.json` and sit beside synthetic values.
- The purchase-gap file's synthetic run (`-m "not slow and not requires_s3"`, at `cbed0921e`): 87 passed, 2 skipped, 1 xfailed. The two skips are `test_other_calls_carry_no_new_columns` with `own_price` and `median_price` under `basis='purchased'`, skipped by design ("a non-purchase rung needs basis=total"); neither runs the rung. The 29 deselected are the cache-gated tests the node ran.

Sue

## §7 PR body draft

Sue, 2026-12-18. For the coordinator to post. The figures were measured against GitHub development (`256224438`), at the merge and again after the first review (`69648c7b0`); the measurement trail is Phases 3 and 4 above and `slurm_logs/gh2147_purchase_gap/`.

---

**Opt-in purchase-gap valuation for `food_expenditures` (issue 2147)**

### What it does

`food_expenditures(valuation='purchase_gap_median')` fills a *purchase gap*. A purchase gap is a `food_acquired` row with `s == 'purchased'`, a positive finite `Quantity` and a blank or zero `Expenditure`. The rung values a gap with an identified unit as `Quantity` times the median unit price (`Expenditure / Quantity`, in the row's own unit `u`) that at least three OTHER households paid for the same food `j`, in the same unit, in the same wave `t`. It tries the cluster `v` first, then `District` and `Region` where `cluster_features` carries them, then the whole country. The `District` step is keyed on `(Region, District)` wherever both exist, because a District label need not name one place (Ethiopia's is a bare code that 95 of its 119 `(t, District)` labels repeat across Regions). The same key splits one Tanzania label, 2020-21 `Mbozi`, which is most likely one district under two Region labels (Mbeya, and Songwe, split from it in 2016); no fill moves there today. A cluster with a District and no Region has no District step. `median_price` keeps its bare-label key. Every step needs the three households, the national one included. A gap that no step serves stays NA; there is no further fallback. Each donor household gives one price per cell.

There is no pass or component key (ruling R4): above the cluster, a cell pools the survey's passes and components. In the six EHCVM rounds with two passes (Burkina Faso 2018-19 and 2021-22, Mali and Niger 2018-19 and 2021-22), 71,727 of 112,261 fills (63.9%) use a cell holding donors from both passes (Burkina Faso 2021-22, which carries `vague` 1 and 2 in both components: 16,433 of 22,555, 72.9%); in Burkina Faso 2021-22, 17,005 of 22,555 (75.4%) use one mixing the panel and the cross-section [corrected 2026-12-20, issue 2162: this read "five rounds ... 55,294 of 89,706 (61.6%)", which left Burkina Faso 2021-22 out]; in Niger 2011-12 and 2014-15, where the pass is a served `visit` level, the cluster step pools it too: 54 of 63 and 33 of 37 fills use a cell holding both passes. Before the build, pooling the passes was measured to cost 0.9 points of accuracy on the shared holdout tests (67.0% to 66.1%) and to complete 2,160 more bills (§5.6).

If `cluster_features` fails, `_valuation_geo` warns (as it always has) and the rung runs on the steps that remain, the cluster and the country; the gaps the District and Region steps would have priced then go to the national step, the least accurate one (the review simulated a refusal: Niger's national fills went from 6,626 to 32,768, Burkina Faso's from 5,103 to 27,759). The broad `except` there predates this PR and is left for #2157, because narrowing it changes `median_price`'s failure behaviour.

Donors are the served purchased rows with a positive amount, a positive quantity and an identified unit, read before anything is filled, minus:
- rows whose `Derivation` key marks an amount estimated from other households, a flagged quantity or a withheld value (`transformations.PURCHASE_GAP_DONOR_CLASSES`; a drift test keeps every registered `Expenditure` key classified);
- rows whose quantity Site Q flags, in either tail (`donors_excluded_implausible_quantity`).

A gap whose quantity Site Q flags, in either tail, is left blank and counted (ruling R11).

It is never the default. Default calls and the existing rungs (`own_price`, `median_price`) are unchanged against development, measured at `69648c7b0`:
- 20 call forms on each of 12 countries, built cold (Ethiopia, Uganda and EthiopiaRHS rerun in fresh roots, 60 pairs, the same result): 240 pairs, all identical in frame, attrs (`derivations` included) and warnings; 14 raise the same error on both sides (no `Aggregate` label column, or no recall window).
- Per wave on Mali, Niger, Ethiopia, Uganda and EthiopiaRHS (default, `basis='total'`, `assume_cache_fresh=True`, the make backend): 121 calls. 99 return identical frames, including the 12 with 0 rows; 9 raise the same error on both sides. In the other 13, the make backend on Ethiopia and Uganda, both sides refuse the measurement's linked blob store and name a different blob; they are identical with the blob masked. The make backend was therefore not measured on those two countries, nor on EthiopiaRHS 1999, 2004 and 2009, where it fails on both sides; those three waves have no food rows [corrected 2026-12-20, issue 2162: this read "on EthiopiaRHS, where it fails on both sides", as if every wave failed].
- 189 call pairs over 21 countries from the validation harness: 0 differ; 30 raise the same error on both sides (a country without `food_acquired`, an `Aggregate` label column or a recall window).

### The API

- `valuation='purchase_gap_median'`, alone under `basis='purchased'` (the default basis) or in a tuple with the non-purchase rungs under `basis='total'`. It composes with `period=`, `labels=`, `numeraire=`, `waves=` and `Feature()`.
- `food_acquired_valued(df, 'purchase_gap_median', geo=...)` gives the acquisition grain: `ValuationSource == 'purchase_gap_median'`, `valuation_price`, `valuation_level` (the rung), `valuation_households` (the other households in the serving cell) and `valuation_withheld` (the Site Q tail that withheld a gap).
- `attrs['valuation_sources']`: `purchase_gaps`, `purchase_gaps_without_unit`, `purchase_gaps_quantity_implausibly_high`, `purchase_gaps_quantity_implausibly_low`, `purchase_gaps_from_zero`, and the rows filled.
- `attrs['valuation_purchase_gaps']`: rows and amount per rung, the donors and the donors excluded (by key, and `donors_excluded_implausible_quantity`), the withheld gaps per tail with the amount a rung would have filled, and the gaps and fills by `Derivation` key.
- `attrs['food_purchase_coverage'][country][wave]['roles']['purchased']['after_valuation']`: per wave, fills, fills and amount by rung, the gaps withheld per tail, the remaining gaps and the households whose gaps are all filled. It survives `Feature()`.
- The framework derivation `::food_expenditures::purchase-gap-median` is listed in `attrs['derivations']` on calls that ran the rung, and only there, on every route; a call on a wave with no food rows fills nothing and lists nothing [corrected 2026-12-20, issue 2162: this read "(including a wave with no food rows)"]. `derivation_inputs` of it returns the rows the calls made earlier in the same process filled, for every country, with the serving rung, the unit price and the number of other households in the serving cell; `wave=` keeps one wave's rows.

### The per-rung columns

On calls that run the rung, and only there, `food_expenditures` carries `Filled_v`, `Filled_District`, `Filled_Region` and `Filled_national` (those of the country's ladder): the part of each summed row filled at that rung, 0 elsewhere. `Expenditure - Filled_national` drops the national fills; `Expenditure` minus every `Filled_` column is the amount the call returns without the rung, to float rounding: the review measured a residue of about 1e-10 under `period='year'` on rows that exist only through a fill. They follow `period=`, `labels=` and `numeraire=`, and are declared `optional`, `monetary` in `data_info.yml`. In a `Feature()` result a country whose ladder lacks a step carries NA there.

### Rulings

- **R2, maintainer, 2026-12-17: "Keep national, disclosed".** Three other households at every rung, national included; no unconditional fallback; every fill carries its rung.
- **R6(ii), maintainer, 2026-12-17: "Okay to revisit Niger ruling".** The opt-in rung may value the Niger 2018-19 rows that "Only previously valued" leaves NA; the default is unchanged; the rows are reported as separate categories; amounts estimated from other households still never donate.
- **R11, maintainer, 2026-12-17: "Leave it blank, counted".** A gap whose quantity Site Q flags is not priced, and is counted. Applied to both Site Q tails, and with flagged rows removed from the donor pool, by the scrum master on 2026-12-18.
- **The per-rung columns: Sue (scrum master), 2026-12-17, implementing the disclosure condition of the maintainer's "Keep national, disclosed" ruling.**
- **After the first review, Sue (scrum master), 2026-12-18:** the District step keyed on `(Region, District)` in this rung only; the warning reworded for gap calls, the broad `except` in `_valuation_geo` left for a follow-up; `derivation_inputs(..., wave=)` filters (ledger §6). A cluster with no Region has no District step: the lane's reading, confirmed by the scrum master, because a null key never pools.
- R1, R3-R10: the scrum master, taking the ledger's recommendations (§6): donors from the served frame; ladder `v` → `District` → `Region` → national; no pass or component key; a generic rung with accuracy stated as EHCVM-only; zero amounts, Niger's rows and BF #2054's rows filled, counted separately; a classification map with a drift test; existing rungs unchanged; disclosure through the framework entry and the acquisition-grain `ValuationSource`; the name `purchase_gap_median` under both bases.

The message of `ddf739c23` attributes the per-rung columns to the maintainer; they were Sue's decision. The message of `003f941ae` says default calls keep their attrs; on a wave with no food rows they did not, until the review fixes (below). The subject of `3d814ad7b` puts the word "fixes" just before "(issue 2147"; it has no `#`, so GitHub closes nothing, but it breaks the lane's rule against a closing word beside an issue number. Published messages are not rewritten.

### Accuracy (EHCVM only)

| rung | share of the six rounds' fills | priced within a factor of 1.25 of its own price | tests |
|---|---:|---:|---:|
| cluster `v` | 23.5% | 75.7% | 232,204 |
| `District` (Burkina Faso, Niger) | 34.1% | 64.4% | 199,628 |
| `Region` | 29.1% | 58.3% | 139,119 |
| national | 13.3% | 45.0% | 23,330 |
| all tests, unweighted | | 66.6% | 594,281 of 597,346 |
| weighted by the rungs of the real fills | | 63.5% | |
| weighted by rung and package of the real fills | | 66.9% | |

Per round the unweighted rate runs from 62.0% (Burkina Faso 2021-22) to 71.9% (Niger 2018-19). 3,065 tests got no price: 3,064 because no rung reached three other households once a fifth was held out, and 1 because Site Q flags its quantity.

Measured through the API: each round's served `food_acquired`, `Country._valuation_geo` and the library's own rung, with the donors' amounts blanked a fifth of the households at a time (five folds within `v`, seed 20261217) and each blanked purchase priced by the rung and scored against its own price. **Caveat on fold size:** holding out a fifth of the households thins every cell more than production does (production leaves out only the recipient's own household), so a test can be served at a coarser rung than production would serve it; and the folds are not those of the V0 research harness. The rung runs on other countries with unknown accuracy.

### Coverage by country

Every wave of each country, `basis='purchased'`, at `69648c7b0`, after the first review (`slurm_logs/gh2147_purchase_gap/review1/coverage_69648c7b0.txt`, `coverage_table.py`). Only Ethiopia's row differs from the merge (`r11_both_tails_c6de07252.txt`): its District step now keys on the Region too. Amounts are in each survey's own currency and recall period, summed over waves. A dash means the country has no such rung. "Unserved" are gaps with a unit and no Site Q flag that no rung serves.

| country | gaps | filled | % | v | District | Region | national | no unit | Site Q high / low | unserved | amount filled |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| Benin | 30,815 | 29,930 | 97.1 | 8,211 | – | 17,882 | 3,837 | 0 | 0 / 0 | 885 | 18,623,341 |
| Burkina_Faso | 37,522 | 36,390 | 97.0 | 8,631 | 19,258 | 3,398 | 5,103 | 36 | 2 / 2 | 1,092 | 29,894,599 |
| Cambodia | 0 | 0 | – | 0 | – | 0 | 0 | 0 | 0 / 0 | 0 | 0 |
| CotedIvoire | 73,478 | 71,520 | 97.3 | 12,330 | – | 41,379 | 17,811 | 0 | 0 / 0 | 1,958 | 49,418,983 |
| Ethiopia | 879 | 794 | 90.3 | 416 | 211 | 122 | 45 | 51 | 7 / 1 | 26 | 45,322 |
| EthiopiaRHS | 53 | 30 | 56.6 | 19 | – | 3 | 8 | 12 | 0 / 0 | 11 | 198 |
| GhanaLSS | 4 | 3 | 75.0 | 2 | – | 1 | 0 | 1 | 0 / 0 | 0 | 32 |
| GhanaSPS | 1,836 | 1,685 | 91.8 | 842 | – | – | 843 | 123 | 1 / 0 | 27 | 111,021 |
| Guatemala | 0 | 0 | – | 0 | – | 0 | 0 | 0 | 0 / 0 | 0 | 0 |
| Guinea-Bissau | 27,673 | 26,707 | 96.5 | 5,828 | – | 17,437 | 3,442 | 0 | 0 / 0 | 966 | 31,253,905 |
| Malawi | 993 | 923 | 93.0 | 391 | 417 | 90 | 25 | 30 | 7 / 0 | 33 | 862,568 |
| Mali | 37,044 | 36,391 | 98.2 | 9,511 | – | 23,563 | 3,317 | 0 | 8 / 0 | 645 | 44,261,826 |
| Niger | 44,430 | 41,360 | 93.1 | 8,592 | 19,134 | 7,008 | 6,626 | 6 | 0 / 0 | 3,064 | 45,751,616 |
| Nigeria | 1,334 | 1,265 | 94.8 | 441 | 661 | 108 | 55 | 30 | 4 / 8 | 27 | 698,189 |
| Panama | 3,129 | 3,103 | 99.2 | 2,019 | – | – | 1,084 | 10 | 2 / 0 | 14 | 8,290 |
| Senegal | 75,275 | 65,926 | 87.6 | 14,146 | – | 42,566 | 9,214 | 17 | 0 / 1 | 9,331 | 83,352,314 |
| Serbia | 0 | 0 | – | 0 | – | 0 | 0 | 0 | 0 / 0 | 0 | 0 |
| Tanzania | 134 | 131 | 97.8 | 65 | 30 | 24 | 12 | 2 | 0 / 0 | 1 | 395,881 |
| Togo | 29,405 | 28,421 | 96.7 | 7,399 | – | 18,805 | 2,217 | 0 | 0 / 1 | 983 | 14,769,977 |
| Uganda | 17 | 11 | 64.7 | 4 | 4 | 2 | 1 | 3 | 2 / 0 | 1 | 87,325 |

Peru has no `food_acquired`. In all, 344,590 of 364,021 gaps are filled. In the six EHCVM rounds of Burkina Faso, Mali and Niger (2018-19, 2021-22), 112,261 of 117,028 gaps are filled (FCFA 111,478,215), and 27,842 households whose purchases had a gap have every gap filled.

### Niger 2018-19 categories (R6(ii))

Niger 2018-19 has 25,908 gaps; the rung fills 23,039 and leaves 2,869. Two categories that the default build leaves NA under "Only previously valued" are counted separately (by the `Derivation` keys on the recipient rows, `valuation_purchase_gaps['gaps_by_key']` and `['filled_by_key']`):

| category | key on the row | gaps | filled | by rung | amount (FCFA) |
|---|---|---:|---:|---|---:|
| never revalued | `computed-last-purchase-quantity` without `flagged-purchase-local-median` | 2,787 | 2,451 | v 221, District 862, Region 676, national 692 | 3,183,961 |
| failed local median | `flagged-purchase-local-median` | 2,872 | 2,165 | national 2,165 | 3,523,228 |

The default call leaves all of them NA, as before. No row carrying `flagged-purchase-local-median` donates. Niger 2021-22 has neither category.

### Cache cost

0. Against development `256224438`, at the merge (`c6de07252`), at `b1224ee18`, after the first review (`69648c7b0`) and at `cbed0921e` (the last commit to touch `lsms_library/`, in text only): 0 of 547 `Country._table_cache_hash`, 0 of 2,280 `Wave._input_hash`, 0 of 44 `build_transforms_fingerprint`, 0 of 38 `framework_imports_fingerprint` (44 `None` on both sides). Positive control at `69648c7b0` and again at `cbed0921e`: a no-op in `df_data_grabber` moves 547 of 547, 2,250 of 2,280, 44 of 44 and 11 of 38. A no-op in each function the review fixes touched (`_attach_table_derivations`, `_unlist_purchase_gap_entry`, `purchase_gap_inputs`, `derivations.call_inputs`, `_qualified_geo_tokens`, `_purchase_gap_ladder`, `_valuation_geo`, `_settle_purchase_gap_derivation`, `_purchase_gap_rung`) moves 0. Earlier controls, from `c6de07252`: a no-op in `_unit_sentinel_mask` moves 3 / 72 / 483 (Ethiopia, GhanaLSS, Uganda); in `food_acquired_valued` or Site Q's predicate (`quantity_audit._tail_verdict`), 0. The probe reads config only and ran locally from archives of each commit. `food_expenditures` is derived at read time and never cached.

### What it does not do

- It is not the default, and changes no default or existing-rung call.
- It does not convert units or price across units: a cell pools only identical unit labels, and the price is per native unit.
- It does not pool waves, and has no recency weighting. It does pool survey passes and components above the cluster (ruling R4; see "What it does").
- It does not fill a gap with no identified unit, a gap Site Q flags, or a gap no rung serves with three other households; those stay NA, counted.
- It does not use amounts it filled, amounts estimated from other households, withheld values, or purchases Site Q flags as prices.
- It does not change Site Q: Site Q still changes no served value.
- It does not claim accuracy outside the six EHCVM rounds of Burkina Faso, Mali and Niger.
- It does not touch non-purchased rows; `own_price` and `median_price` do that, unchanged.

### Changes after the first review

The review's arithmetic stood (an independent reimplementation matched all 114,946 fills). Its findings, as fixed at `69648c7b0` (tests at `3ce399dd5`):

- **Ethiopia's `District`** is a bare code that 95 of its 119 `(t, District)` labels repeat across Regions. This rung now keys the District step on `(Region, District)` wherever both exist. Ethiopia's fills by rung go from 416 / 308 / 48 / 22 to 416 / 211 / 122 / 45 and its filled amount from 50,447 to 45,322 birr; the fill count (794) does not change. Tanzania has one such label (`Mbozi`, 2020-21), most likely one district under two Region labels (Songwe was split from Mbeya in 2016), which the key splits; no fill moves, because no Tanzania gap is filled in a `Mbozi` cluster; no other country has one, and the six EHCVM rounds are unchanged. A cluster with a District and no Region gets no District step, because a null key never pools (only Uganda has such clusters, 4, and no fill moves). `median_price` keeps its bare-label key; its same defect is left for #2156.
- **Passes and components are pooled** above the cluster (R4), and this body now says so, with the shares and the measured cost ("What it does").
- **A wave with no food rows** listed the framework entry on a default call. The derivations step of `_finalize_result` now takes the entry back out on every route; only a call that ran the rung lists it. Tested on Mali 2017-18 and EthiopiaRHS 2009 (default, `basis='total'`, `assume_cache_fresh=True`). Measured per wave on Mali, Niger, Ethiopia, Uganda and EthiopiaRHS: those 0-row frames are now identical to development's, attrs included.
- **The ladder warning** no longer tells a `purchase_gap_median` call that "the national rung is an unconditional fallback". Other calls get the old text unchanged. If `cluster_features` fails, the rung still degrades to the cluster and national steps, with a warning; narrowing that `except` would change `median_price` and is left for #2157.
- **The user guide's EHCVM totals** were from before the merge; it now gives 112,261 of 117,028 gaps, 27,842 of 31,532 bills and 14,910 national fills.
- **Tests** now pin, without survey data, that only purchases donate, that the cell is keyed on `u`, that a fill never donates at a later step, that a null `v` or `j` never pools, and that `period=` rescales `Filled_*`; and the test that `median_price` keeps its bare District key now tells the two keys apart. Each was run against a mutant of its rule and failed. An empty-string label is not null and still pools (GH #2038, unchanged here).
- **`derivation_inputs(KEY, wave=...)`** now returns that wave's rows. The cache-gated tests skip only on a missing source file, and none runs the rung inside a `try`. The floor's comment no longer says the inputs let a user redo it.
