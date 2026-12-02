# Prior-Art Ledger — GH #1911 `Feature` refuses table-gated / invalid kwargs up front

> Per-task ledger. Inherits `STANDING.md`; cites `CLAUDE.md` rather than
> re-copying it. Base: GitHub `development` 3364ad412.

**Search tier used:** ripgrep + git floor. The gitnexus MCP server did not
connect this session (CONNECTION_CLOSED), so call-site sweeps are `rg`.

## §1 Task, restated
`Feature(table)(countries, **kwargs)` forwards every kwarg named in a country's
generated table method's signature (`feature._method_parameters`). Every
generated method (`Country.__getattr__`'s inner `method`) has one signature, and
refuses by **table name** (`units=` off `food_prices`/`food_quantities`,
`age_cuts=` off roster-derived tables, `basis=`/`valuation=` off
`food_expenditures`, `volume_as_mass=False` off the two food tables, `period=`
off `recall.PERIOD_TABLES`) or by **value** (`basis` not in
`{purchased,total}`, an unknown `valuation` rung or `valuation` without
`basis='total'`, `labels=` neither str nor `{str: str}` dict, an unknown
`period`). Feature's per-country `except Exception` turns each such refusal
into "Failed to load" and returns the 0x0 `_empty_assembly` with empty `attrs`:
a caller error read as absence (CLAUDE.md "A Failure Must Not Read as Absence",
GH #1546). Fix: decide the country-independent refusals ONCE, before the
country loop, by calling the SAME rule `Country` calls, so `Feature` raises
the identical exception and message and builds no country. Names outside the
signature (`foo=1`) keep the documented "ignored with a warning". The scalar
`labels=` on a table with no `j` (`_finish_legacy_result`'s j-guard) is a
separate decision and out of scope.

## §2 Existing machinery (this task's area)

| symbol | path:line (base 3364ad412) | what it does | tested? | reuse / extend / new |
|--------|-----------|--------------|---------|----------------------|
| `Feature.__call__` `period=` pre-check | `lsms_library/feature.py:1173-1185` | refuses `period=` up front on a non-`PERIOD_TABLES` table and validates its value; the comment names exactly this defect ("N 'Failed to load' warnings and an empty frame -- which is not a refusal") | `tests/test_recall_period.py::TestFeature::test_food_prices_is_refused_up_front`, `::test_a_bad_value_is_refused_up_front` | **extend** (generalise to every gated kwarg) |
| `recall.period_refusal` / `period_days` | `lsms_library/recall.py:677-700` | one message for Country and Feature "so the two cannot drift" | same | reuse (called from the shared gate) |
| generated method refusals | `lsms_library/country.py:8102-8197` | inline table/value refusals, before any data read | `tests/test_recall_period.py` (period), `tests/test_own_production_valuation.py` (basis/valuation), `tests/test_age_intervals.py` (age_cuts) | **extend**: lift the country-independent part into one module-level function both call |
| `_split_labels_arg` | `lsms_library/country.py:494-524` | `labels=` type check (str / `{str: str}` dict), TypeError otherwise | `tests/test_label_selection.py` | reuse |
| `transformations._normalize_valuation_arg` | `lsms_library/transformations.py:3470` | `valuation=` rung validation | `tests/test_own_production_valuation.py` | reuse (unchanged) |
| `feature._method_parameters` + per-country filter | `lsms_library/feature.py:15-20`, `1297-1305` | forwards a kwarg iff in the method signature, else warns "does not accept ... ignored" | indirectly | reuse unchanged (unknown names) |
| Contract B degrade (`LabelUnavailableError`, `UnitsUnavailableError`, `PeriodUnavailableError`) | `lsms_library/feature.py:1374-1390`; `.claude/skills/add-feature/food-acquired/aggregate-labels/SKILL.md` | a country that cannot HONOUR a well-formed request is dropped with one aggregated warning + `attrs` marker | `tests/test_feature_required_index.py`, `tests/test_label_selection.py` | unchanged; this task is the complement — a request no country could honour is refused, not degraded |
| `_empty_assembly` (GH #1456) | `lsms_library/feature.py:347` | shaped 0-row result when no country survives | `tests/test_feature_required_index.py` | unchanged |
| GH #508 forwarding-by-signature | commit `a64733ed5` | introduced forwarding; signature already carried `units`, `age_cuts` | — | origin of the defect |
| currency / numeraire gating | `feature.py:1163-1173`, `1263-1264` (`is_monetary_table`) | Feature validates and gates these itself, per table | `tests/test_currency*.py` | unchanged by instruction |

## §3 Definitions & conventions in force
- **Refusal vs degrade.** A refusal is a caller error the request itself makes
  (wrong table, wrong value) and must raise; a degrade is a well-formed request
  a given country cannot honour (Contract B, PR #550; aggregate-labels skill
  "The raise-vs-degrade line ... is load-bearing"). `feature.py:1175-1180`.
- **One message, two front doors.** `recall.period_refusal` docstring: "One
  message for ``Country`` and ``Feature`` so the two cannot drift."
- **Generated-method kwarg surface.** `docs/guide/data-methods.md:22-24`:
  "passing one where it does not apply raises `TypeError` naming the methods
  that do accept it, rather than being silently ignored." (generated from
  `doc_parts`; do not hand-edit).
- **A failure must not read as absence** — CLAUDE.md §"A Failure Must Not Read
  as Absence (GH #1546, ...)".

## §4 Invariants & assumptions
- Cache: anything that reaches a build fingerprint re-warms the corpus.
  `Country.__getattr__` is a dunder, skipped by the closure walk
  (`_build_registry._closure_parts`, `name.startswith("__")`), so the generated
  method body is in no fingerprint; a NEW module-level name in `country.py` is
  walked only if some fingerprinted function references that name
  (`_closure_parts` resolves `co_names` as module globals, then as methods of
  the module's classes). Measure, don't assume (CLAUDE.md "Cache Behavior").
- Order of the generated method's refusals is observable (which error wins
  when two kwargs are bad); keep it: labels -> age_cuts -> units -> basis ->
  valuation -> period -> volume_as_mass -> currency -> numeraire -> waves.
- `period=` claims a one-shot handoff (`recall._claim_period_handoff`) AFTER
  its refusal; that claim is per-country state and stays in the method.
- `currency`/`numeraire` gating is per (table, country) (`is_monetary_table(
  name, self.name)`) and Feature already gates them per table — leave both.
- `waves=` and `market=` validation is per country — not table-gated, stays
  in the loop.
- Fake `Country` classes in tests (`_PeriodCountry`, `Provider`) define table
  methods directly; the up-front gate must not depend on the Country class
  handed to Feature.

## §5 Reuse decision

| quantity | decision | reason |
|----------|----------|--------|
| table-gated + value refusals | **extend**: lift into one `country.py` module-level function called by the generated method and by `Feature` | the rule must live in one place; the inline checks are country-independent except currency/numeraire/waves |
| `period=` pre-check in Feature | **reuse/subsume** | becomes one case of the general gate; same message (`period_refusal`) |
| which kwargs Feature gates | **reuse** the gate function's own signature (`_method_parameters`) | no second list of names in feature.py |
| unknown-name warning | **reuse** unchanged | documented behaviour |
| `units=` VALUE validation (`'bogus'`) | **out of scope (residual)** | its valid sets are locals of `food_prices_from_acquired` / `food_quantities_from_acquired` (`transformations.py:4110,4319`); Country validates only after reading `food_acquired`. Lifting it into the gate means editing `transformations.py`, which `framework_imports_fingerprint` folds into every Ethiopia/GhanaLSS/Uganda hash (CLAUDE.md "What a kg-factor edit costs in caches") |
| `age_cuts=` VALUE validation (`(5, 5)`) | **out of scope (residual)** | lives in `transformations.age_intervals` (`transformations.py:636-642`), reached only after the roster read |

## §6 Open questions for the human
- Two value checks still read as absence through Feature, measured on the
  branch in a private root: `Feature('food_prices')(['Malawi'],
  units='bogus')` and `Feature('household_characteristics')(['Malawi'],
  age_cuts=(5, 5))` each return (0, 0) with a "Failed to load ...
  ValueError" warning, after the country's read. Lifting them into the gate
  means moving their rules out of `transformations.py` (§5); for `units=` that
  costs a three-country re-warm. Decision for the dispatcher.
- Scalar `labels=` on a table with no `j` (issue's "Related, separate"):
  untouched.

---
### Phase 3 — verification
- `country._check_table_kwargs` — **OK (anchored on §2, §4)**: a move, not a
  rewrite, of the generated method's country-independent refusals; same
  checks, same messages, same order (labels -> age_cuts -> units -> basis ->
  valuation -> period -> volume_as_mass). The only reordering: the period
  handoff claim now follows the volume_as_mass refusal (before, a valid
  period= could be claimed and then refused for volume_as_mass).
- Generated method — **OK (§4)**: keeps the period claim, currency,
  numeraire and waves checks; `_claim_period_handoff`,
  `_offer_period_continuation`, `PeriodUnavailableError` stay imported in its
  period branch (used further down).
- `Feature.__call__` — **OK (§2 extend, §5)**: the `period=` block is
  subsumed by the gate, called with exactly the gate's own parameters
  (`_TABLE_GATED_KWARGS`, derived from its signature); no table list in
  feature.py (pinned by a test). Order, as in the generated method: unknown
  table name first (so `Feature('food_expenditure')(period='day')` names the
  typo), then the gate, then `currency=` / `numeraire=` (review item 2; both
  pinned by tests).
- One-shot iterators (review item 1) — **CONTRADICTION fixed (§4)**: the
  up-front check reads `valuation=` (`_normalize_valuation_arg` does
  `tuple(valuation)`), and Feature then forwarded the same, now spent,
  generator to every country. The gate now returns the kwargs to pass on,
  with a one-shot `valuation=` / `age_cuts=` iterator materialized as a tuple
  (re-iterables unchanged); Feature and the generated method both use the
  returned values. That also fixes the generated method's own pre-existing
  copy (base spent a `valuation=` generator before the transform read it)
  and an `age_cuts=` iterator reaching only Feature's first country. A
  `waves=` iterator should still reach only the first country whole (not a
  gated kwarg; `Country._validate_waves` snapshots it per country). That is
  read from the code, not measured, and left untouched.
- Not a REINVENTION: the gate reuses `_split_labels_arg`,
  `_normalize_valuation_arg`, `recall.period_refusal`/`period_days`.
- Cache (§4): 0 of 38 `build_transforms_fingerprint`, 0 of 162
  `Country._table_cache_hash`, 0 of 975 `Wave._input_hash` moved (Malawi,
  Uganda, GhanaLSS, Albania, Ethiopia, Niger, Tanzania; base 3364ad412 vs
  branch). Closure walk: `_check_table_kwargs`, `__getattr__` and
  `_split_labels_arg` are in no build closure; a simulated edit to the gate
  moves 0 of 7 btf and 0 of 170 framework-import sets, the positive control
  (`df_data_grabber`) 7 of 7 and 62 of 170.
- Contract B (§2) unchanged: a well-formed request a country cannot honour
  still degrades (`tests/test_feature_required_index.py`); one fixture there
  passed `units=` to `food_expenditures` and was retargeted.
