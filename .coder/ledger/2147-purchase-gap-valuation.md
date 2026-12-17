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
- **Ladder**: `v` → `Region × Rural` → `Region` → national (R3). Every cell is keyed on `(t, j, u)` plus the geography.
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
- **V2**: API coverage per round, before and after. Report partial bills, lines filled per ladder level, amount added, and donors excluded per key. Arm (i)+(ii)+(iii)+(iv) of V0 should match this to the row. That match is the parity check between harness and library.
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
   So at least 3,464 of the 8,621 are reached by the ladder. "Unreachable" holds for physical conversion and spelling, which need the household's own last purchase. It does not hold for a price ladder.
2. **The 23,514 coverage and 67–69% accuracy do not transfer to the API as built.** The served frame differs in donors, keys and recipients (§4.12).
   - The served donor pool is ≤ 723,729 − 117,035 = 606,694 non-gap purchased rows, before the #1984 unit rule and the 9,355 Niger exclusions [ledger:1985, issue:2084, arith]. The research scored 634,395 held-out donor lots [research].
   - The difference is the unmatched last-purchase lots: up to 61,488 lines with a positive bill and a failed unit comparison [ledger:1985].
   - Those lots sit in the *purchase* package's cells. The gaps ask for the *consumption* package's cells, so where the loss bites is unmeasured. V0 (i) measures it.
   - The research also holds out a fifth of donors, which makes its coverage conservative. The net direction is unknown.
3. **Accuracy is scored on donor lots, not on gaps** (V3 limit). The issue's reweighted 65.7% is the better headline.
4. **BF #2054**: the two 9,999 panel bills are served NA, so they are gaps the rung would fill. The research excluded them as `burkina_excluded`.
5. **#2147 "each rung needs ≥3 other buyers of the same food, component, pass …"**: there "food" is the raw product code. The API's `j` is harmonized, and pass and component are not served (R4).
6. **Docs that must change with the implementation**:
   - `data-methods.md:39` ("`valuation=` … (with `basis='total'`)") is generated from `doc_parts`, so edit `country.py` and re-run `make docs-gen`;
   - the `food_acquired_valued` docstring ("deliberately not a candidate");
   - `docs/guide/country.md` § "How complete is a food bill?".
   Not a contradiction: `data-methods.md:445` concerns non-purchase roles.
7. **Hazard, not a contradiction**: `_level_or_column` is defined twice (`transformations.py:3498`, `:4903`), and the second shadows the first. Editing `:3498` is a no-op. Editing `:4903` moves three countries' hashes.

## §6 Open questions for the human (rulings)

Each item gives the options, a recommendation, and what it blocks.

- **R1. Donor pool (the master fork).** It decides coverage, whether recency is visible, the pass key, the cache cost and the accuracy claim.
  - **D1**: the served frame only, read-time, generic, 0 hashes. Donors are the matched lots; recency is invisible.
  - **D2**: EHCVM read-time supplement. Re-read the last-purchase lots through `ehcvm.inputs_last_purchase` on each call, in their own package, mapped to the served `u` spelling. That is slow (a raw re-read per call), adds EHCVM-specific code, and still costs 0 hashes.
  - **D3**: serve the last-purchase lot and the recency code as optional columns of EHCVM `food_acquired`. This edits `ehcvm.py`, which re-warms all 8 EHCVM countries cold. It needs a canonical-schema decision, and it makes recency and "never" exclusions possible.
  - **Recommend D1 now**, with V0 (i) deciding whether D3 is a follow-up. **Blocks**: everything.
- **R2. Support and fallback.**
  - (a) reuse `median_price_valuation` as is: ≥ 10 rows, unconditional national fallback;
  - (b) ≥ 3 distinct households at every rung, national included, else NA;
  - (c) ≥ 3 locally and ≥ 10 nationally.
  - **Recommend (b).** It is the research ladder, and it matches the ruled Niger #1708 precedent (≥ 3 at cluster and region, else NA, held-out evidence at `Niger/2018-19/_/mapping.py:422-437`).
  - Implementation **Option A**: a new ~30-line ladder (§5). **Option B**: call `median_price_valuation(threshold=3)` and use `_observe_cells` to mask its unconditional-fallback rows. Option B adds no ladder code, but it counts rows and leans on a hook whose comment scopes it to the food audit (`transformations.py:9853-9856`). **Recommend A.** **Blocks**: method.
- **R3. Geography.**
  - (a) `v` → `District` → `Region` → nation (today's rungs);
  - (b) `v` → `Region × Rural` → `Region` → nation (research);
  - (c) `v` → `District` → `Region × Rural` → `Region` → nation.
  - **Recommend (b)**: it is what was validated, and Mali has no `District`. V0 (vi) can test (c). **Blocks**: `_valuation_geo` change.
- **R4. Pass and component keys.**
  - (a) omit them. The `v` rung separates both by construction; coarser rungs pool.
  - (b) add a `(t, v)` pass column to `cluster_features` and derive the BF 2021-22 component from the `CS_` prefix. The wave `data_info.yml` edit re-warms those six waves.
  - (c) serve `vague` in `food_acquired`, an `ehcvm.py` edit that re-warms 8 countries.
  - **Recommend (a)**, unless V0 (iii)/(iv) shows a material loss. **Blocks**: keys.
- **R5. Scope.**
  - Generic: any country with purchased gaps, with the accuracy claim stated as EHCVM-only.
  - An EHCVM-only gate.
  - **Recommend generic**, with V4 coverage reported per country. **Blocks**: gate and docs.
- **R6. Which gaps.**
  - (i) Zero amounts: the library already treats 0 as unreported (`:3713`), but the research excluded `reported_zero`.
  - (ii) **RULED 2026-12-17 (maintainer): "Okay to revisit Niger ruling."** These are Niger 2018-19's 2,787 never-revalued and 2,872 failed local-median rows.
    - The opt-in rung **may** value them.
    - The default is unchanged: without the opt-in they stay NA, exactly as "Only previously valued" leaves them.
    - Report and test the rows the rung fills as a **separate category** from the other gaps. Add `niger_flagged_never_revalued` and `niger_local_median_failed` to `valuation_sources`, and to `after_valuation` in `food_purchase_coverage`. Add a cache-gated test that counts each category and checks the default leaves them NA.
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
### Phase 3 — verification (fill at task end)

Not yet run: this lane is design only. At implementation, check each new or changed symbol against §4.1–§4.16 and §5. Report `CONTRADICTION`, `REINVENTION` or `OK (anchored on §N)`.

Sue
