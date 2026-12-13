# Prior-Art Ledger — GH #1698 sale-state donor keys in `median_price_valuation`

Base `44a92158d` (development). Inherits `STANDING.md`, `CLAUDE.md` and
`lsms_library/data_info.yml`. Line anchors are at the base.

**Search tier used:** ripgrep + git floor (GitNexus tools not loaded in this
session). No survey data: source-only work and synthetic frames.

## §1 Task, restated

Ruling @ligon 2026-12-01 on issue 1698: keep the default, in which
`median_price_valuation` keys both the price pool (donors: rows with a usable
observed sale price) and the price lookup (recipients: every row) on the same
`item_keys`, so `('j', 'condition')` uses the harvest `condition` on both
sides. Add an explicit, default-off option by which donors are keyed on the
sale's own state (`Condition_sold`) while recipients keep their harvest
`condition`. Document the loss semantics the issue measured (four-country
replay of 2026-11-26: 414 rows newly valued, 12,116 lose a price). No
cross-state fallback. Read-path transform only; no country, cache, schema or
default change.

## §2 Existing machinery (this task's area)

| symbol | path:line | what it does | tested? | reuse / extend / new |
|--------|-----------|--------------|---------|----------------------|
| `median_price_valuation` | `lsms_library/transformations.py:9162` | per-kg sale price; `(geo, *item_keys)` ladder finest to coarsest, then national; unconditional national median; value = price x quantity | `tests/test_median_price_valuation.py`, `tests/test_gh1254_wave_price_pooling.py`, `tests/test_gh1093_declared_unit_consumers.py` | extend (keyword-only option) |
| `_series` (nested) | `transformations.py:9379` | resolves a name to an index level (first) or column; `ValueError` otherwise | via the above | reuse for the donor column |
| effective `t` grouping | `transformations.py:9416-9420` | prepends a carried `t` unless `pool_waves` (GH #1254) | `test_gh1254_wave_price_pooling.py` | reuse; `t` is never substitutable |
| `_cell_median` / count / national fallback | `transformations.py:9447-9472` | `groupby(keys).transform(...)`: group and broadcast on the SAME keys | as above | extend: group on donor keys, look up on recipient keys, only when the option is set |
| `_weighted_median` | `transformations.py:9024` | weighted cell median; already groups on a positional frame and then `reindex`es on a lookup built from `keys` | `test_median_price_valuation.py` weighted tests | extend with an optional lookup-key list (default = `keys`, unchanged) |
| `_sold_kg_factors` | `transformations.py:9100` | GH #824 precedent: price side reads `Unit_sold`; ONLY actual NA (or absent column) falls back to harvest `u`; sentinels never do | `test_median_price_valuation.py` sold tests | precedent for the NA-hold rule; not called differently |
| `_median_price_rung` | `transformations.py:3796` (call `:3874`) | food valuation caller; `item_keys=('_t','_j','_u')`, no option | `tests/test_own_production_valuation.py` | unchanged (option unset) |
| guide text | `docs/guide/feature.md:85-94` | documents the symmetric donor/recipient keys (#1888 / #1841) | docs | extend |
| fingerprint guard | `tests/test_build_transform_hash.py:433` | `median_price_valuation` must not reach any `build_transforms_fingerprint` closure | yes | reuse as the cache check, plus a base/candidate fingerprint comparison |

No existing donor/recipient key split exists anywhere in `transformations.py`
(`rg -i 'donor|recipient'`: one unrelated comment at `:4946`).

## §3 Definitions & conventions in force

- `condition`: crop_production INDEX level, harvest state; `unknown_condition`
  is a real value, never NA (`data_info.yml:1062-1132`).
- `Condition_sold`: optional COLUMN, state at sale, same vocabulary (YAML
  alias); NA where the wave records no sold-condition column or there was no
  sale (`data_info.yml:1454-1472`). Farm-level sale rows carry
  `condition='unknown_condition'` with the sale's state in `Condition_sold`
  (Malawi `malawi.py:2519,2578`; Mali `mali.py:950`; Niger `niger.py:611`).
- `shell_not_applicable` is a survey answer, distinct from `unknown_condition`
  (`data_info.yml`, Malawi note under `condition`).
- Issue 1698 replay (2026-11-26): donor key only changes, recipients keep
  harvest condition; waves without a usable sale state are unchanged controls;
  holding true-missing sale states at their harvest keys gave the same result;
  an explicit `unknown_condition` sale label is not missing.
- GH #824 ruling (`824-sold-unit-consumer.md` §3): only actual NA licenses the
  harvest-side fallback; sentinel labels never do.
- GH #1254 (`1254-wave-price-pooling.md` §3): `t` stratifies every rung and the
  national fallback unless `pool_waves=True`.

## §4 Invariants & assumptions

- With the option unset (`None`, also `{}`), output values, dtypes, index and
  `attrs` are bit-identical to the base on the same input. The default code
  path is left textually unchanged; the new path is a separate branch.
- Recipients always use their own `item_keys`; geography and `t` are shared by
  donor and recipient (a donor sits in its own cluster and wave).
- Threshold counts ROWS of usable donors under the donor keys; the national
  rung and the unconditional national median are keyed on the donor keys too,
  so a recipient whose key cell has no donor stays unpriced (no cross-state
  fallback, per ruling).
- No input mutation; `kg_qty`, sold-unit conversion, weights, positive-price
  screen and `attrs['sold_quantity_conversion']` unchanged.
- `transformations.py` is read-path: no symbol may reach a
  `build_transforms_fingerprint` closure (`test_build_transform_hash.py:433`).
  `framework_imports_fingerprint` can still fold it for a country whose
  `_/*.py` imports a transform whose closure reaches the edited code
  (CLAUDE.md, "What a kg-factor edit costs in caches"). Measure, do not assume.

## §5 Reuse decision

| quantity | decision | reason |
|----------|----------|--------|
| parameter shape | new keyword `donor_keys`, a mapping `{item_key: donor_column}` | Names exactly which key position donors read from another column; every other key (crop, wave, geography) stays shared. Generalizes to any item key with a sale-side twin without a condition-specific name. Rejected: `price_state_col='Condition_sold'` (issue option (a)) hard-wires `condition` and its "default where present" contradicts the ruling's default; a parallel `donor_item_keys` tuple is positional, repeats the shared keys and leaves the NA pairing implicit. |
| missing donor value | extend #824 rule: an NA donor value keeps the donor's own item-key value ("held") | Matches the replay's controls (absent-field waves unchanged; true-missing held at harvest keys gave the same result) and #824's NA-only fallback. Any recorded label, including `unknown_condition`, `other_condition`, `shell_not_applicable` or `''`, is used as recorded. Held is a donor-keying rule, not a recipient fallback. |
| column absent from the whole frame | `ValueError`, as for any other named key | An explicit option naming a missing column is more likely a mistake than a request for the default; a caller can add an all-NA column to get the held rule. A column absent from one wave of a stacked frame is NA there, so that wave is held (unchanged). |
| keys allowed | mapping keys must be in `item_keys`; `t` refused | geography is not an item key; `t` substitution would undo #1254 within-wave pooling (`pool_waves` governs it). |
| cell median / count / national | extend: group on donor keys, `reindex` on recipient keys | same statistic as `transform`; only the lookup differs. Weighted path reuses `_weighted_median` with a lookup-key argument. |
| disclosure | new `attrs['donor_key_substitution']`, only when the option is set | mirrors `sold_quantity_conversion`; counts donors, held and moved per mapped key. Absent on the default path, so default `attrs` stay identical. |

## §6 Open questions for the human

- Whole-frame absence raises rather than holding every donor. Revisit if a
  pooled caller wants a silent no-op for countries without `Condition_sold`.
- No cross-state fallback (ruled out); any later fallback is a separate issue.

---
### Phase 3 — verification

- `median_price_valuation(donor_keys=...)` — OK (§4, §5): the default
  branch keeps the original statements (`_cell_median`, `transform('sum')`,
  national `_cell_median`); the option is a separate branch. 1,200 calls on
  200 seeded random frames (units and explicit-kg denominators, weights,
  `('j','condition')`, `pool_waves`, three ladders) are bit-identical,
  base `44a92158d` vs candidate, in float bit patterns, dtypes, index and
  `attrs`. A brute-force per-row oracle of the option (NA held at the
  harvest key, donor-keyed threshold, donor-keyed national fallback, no
  cross-key borrowing) agrees on 5,004 rows over 150 random frames.
- `_donor_item_keys` — OK (§3, §5): NA-only hold mirrors `_sold_kg_factors`
  (#824); recorded labels, `unknown_condition` and `shell_not_applicable`
  included, pool under themselves. Not a REINVENTION: no existing helper
  splits donor and recipient keys.
- `_weighted_median(lookup_keys=None)` — OK (§2): only the lookup index
  changes; `None` keeps `keys`, so every existing caller is unchanged.
- Docs — OK (§1, §3): docstring and `docs/guide/feature.md` quote the
  issue's replay numbers without re-measuring them.
- Cache — OK (§4): 0 of 27 `build_transforms_fingerprint` values and 0 of
  125 `framework_imports_fingerprint` tuples move (121 non-empty), base vs
  candidate. None of `median_price_valuation`, `_weighted_median` or
  `_donor_item_keys` is in any build closure or any country/wave import
  closure; the GhanaLSS import closure reaches 30 other transformations
  symbols, so the walk does see that module.
