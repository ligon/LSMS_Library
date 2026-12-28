# Prior-Art Ledger — fw27-read-path-audits-and-guards (issues 2250, 2032, 2281)

> Per-task ledger. Inherits the repo §0 baseline in `STANDING.md`.

**Search tier used:** ripgrep+git floor (`read_file` + targeted Python/git scans across `lsms_library/`, `tests/`, and `docs/guide/`).

## §1 Task, restated
Address three zero-hash read-path framework issues on `development`:
1. **Issue 2250**: `food_audit.valuation_support(current=)` keys households on `(t, i)` alone, ignoring a `country` index level on `current=` and treating a `country` column as a geographic area, while accepting colliding area-label spellings (`'X '` vs `'X'`, `'x'` vs `'X'`, `10` vs `10.0`) as distinct places (`elsewhere`). Slice `current=` to the food input's country and drop `country`, refuse ambiguous multi-country or missing-country `current=` inputs, refuse normalized area-label collisions within any `current=` area column, and document selecting only area columns in the docstring and `docs/guide/country.md`.
2. **Issue 2032**: `Feature('food_acquired')` drops `visit` on multi-visit countries, sums `Quantity` and `Expenditure`, and attaches `attrs['common_grain_pairing']` (`feature.PAIRING_ATTR`, landed in PR #2213 / `f2a57a178b`), but `Metrology.capeau_dercon` and `Metrology.hierarchical_capeau_dercon` still accept collapsed frames and fit distorted prices on cross-visit sums. Guard `metrology._fit_food._report_index` to refuse frames whose `attrs['common_grain_pairing']` records summed multi-row groups for any country present in the frame, directing callers to native `Country(name).food_acquired()`.
3. **Issue 2281**: `optional: true` in `data_scheme.yml` disarms Site B (`null_read_audit.audit_declared_columns`) across all waves of a country, whereas genuine absences are often wave-grain (`Niger` `plot_features.SoilFertility` in `2011-12` and `2014-15`; `Niger` `cluster_features.Latitude` and `Longitude` in `2014-15`). Extend `countries/{C}/_/absent_columns.yml` (`lsms_library/absent_columns.py`) with optional `status: not-asked | asked-not-distributed` plus required `evidence:` so Site B suppresses `NullReadWarning` / `NullReadError` for those evidenced `(country, table, column, wave)` cells and nothing else, while retaining `AbsentColumnArrivedWarning` if values later arrive and preserving Site-B warnings on plain script-absence entries (e.g. `Albania/_/absent_columns.yml`).

## §2 Existing machinery (this task's area)

| symbol | path:line | what it does | tested? | reuse / extend / new |
|--------|-----------|--------------|---------|----------------------|
| `_axis`, `_scope`, `_exact_key`, `_current_areas`, `valuation_support` | `lsms_library/food_audit.py:31, 54, 272, 285, 413` | Read-only valuation-support audit (`current=` added in GH #2085) | yes (`tests/test_gh2085_current_area_support.py`) | extend `_current_areas` & `valuation_support` |
| `PAIRING_ATTR`, `_pairing_record` | `lsms_library/feature.py:939, 943` | Records `groups_summed`, `quantity_with_amount_only`, `pair_with_partial` on collapsed `Feature` frames | yes (`tests/test_gh2032_common_grain_pairing.py`) | reuse in `metrology/_fit_food.py` |
| `_report_index`, `fit_food` | `lsms_library/metrology/_fit_food.py:32, 523` | Validates food acquisition frame for `capeau_dercon` and `hierarchical_capeau_dercon` | yes (`tests/test_metrology_*.py`) | extend `_report_index` with `PAIRING_ATTR` guard |
| `absent_columns`, `check_against_scheme`, `report_arrivals` | `lsms_library/absent_columns.py:85, 93, 110` | Per-country wave-grain absent required-column registry (`countries/{C}/_/absent_columns.yml`, PR #2501) | yes (`tests/test_required_column_absent.py`) | extend with `status` + `evidence` & `site_b_absent_columns` |
| `audit_declared_columns`, `check_declared_columns`, `_format_null_read_report` | `lsms_library/null_read_audit.py:280, 494, 354` | Site B null-content audit on built tables (`_EXCLUDED_CALLABLES`, `_build_registry.py:287-290`) | yes (`tests/test_null_read_guard.py`) | extend to honour evidenced wave-grain entries |
| `Country._serve_absent_required` | `lsms_library/country.py:6751` | Validates `absent_columns.yml` against scheme and fires `report_arrivals` on every read (`_finalize_result` excluded) | yes (`tests/test_required_column_absent.py`) | retain the emitted Niger fertility field in place (GH #1944) |

## §3 Definitions & conventions in force
- `Niger/_/CONTENTS.org:343-415` (GH #323 / #592): Niger `2014-15` `cluster_features` `Latitude` / `Longitude` are *asked-not-distributed* (`ecvma2_quest_men_p1.pdf` Section 0B item 21 was withheld from `ECVMA2_MS00P1.dta`, and WB catalog 2676 ships no EA offsets or geovariables file among its 74 data files).
- `Niger/_/CONTENTS.org:6298-6308` & `Niger/_/data_scheme.yml:180-183, 300` (GH #2187, ruling @ligon 2026-12-22): `plot_features.SoilFertility` stays required; neither ECVMA agriculture questionnaire (`2011-12`, `2014-15`) asks parcel soil fertility (`not-asked`), whereas EHCVM (`2018-19`, `2021-22`) asks `s16aq20`.
- `Albania/_/absent_columns.yml` & `tests/test_required_column_absent.py:108-111, 299-301`: entries in `absent_columns.yml` without an evidenced `status` (`not-asked` / `asked-not-distributed`) allow script-path rounds to serve typed empty required columns while keeping Site B's `NullReadWarning` active.

## §4 Invariants & assumptions
- `food_audit.py` and `metrology/_fit_food.py` are pure read/analysis modules outside every build fingerprint closure; `absent_columns.py` and `null_read_audit.py` are read-path only (`absent_columns.yml` is excluded from build inputs, and `null_read_audit.*` + `Country._finalize_result` are in `_EXCLUDED_CALLABLES`). Zero build/table/wave cache hashes may move.
- Arbitrary-precision integer codes above `2**53` must not collide via float64 rounding during normalized area-label comparison in `food_audit._current_areas` (use `Decimal` on integer text rather than `float`).
- Slicing a multi-country `Feature('food_acquired')` frame down to a single-visit country whose rows were NOT summed across visits (so `common_grain_pairing` has no entry for that country) must still be accepted by `Metrology.capeau_dercon`.

## §5 Reuse decision

| quantity | decision (reuse / extend / new) | reason |
|----------|--------------------------------|--------|
| Country recovery & slicing in `valuation_support(current=)` | extend | Reuse `_axis` and `_exact_key` in `food_audit.py` to slice `current=` to the food input's country and drop `country` |
| Normalized area-label collision check | new (local helper in `food_audit.py`) | `_normalized_area_spelling` using `strip` + `casefold` + exact `Decimal` numeric form catches `'X '` vs `'X'`, `'x'` vs `'X'`, `10` vs `10.0` vs `'10'` without float64 rounding |
| Common-grain pairing refusal in `Metrology` | extend | Check `food.attrs.get(PAIRING_ATTR)` for countries present in `rows` inside `metrology._fit_food._report_index` |
| Wave-grain Site-B verdicts | extend | Extend `absent_columns.yml` entries with optional `status: not-asked \| asked-not-distributed` + required `evidence:`; read via `site_b_absent_columns` in `null_read_audit.audit_declared_columns` |

## §6 Open questions for the human
- None; the user explicitly approved extending wave-grain absent-column declarations (`"P2 wave grain: Yes, extend"`).

---
### Column order on Niger survey slices

GH #1944 checks that a warm ECVMA request equals the corresponding rows
of the full plot table. Both ECVMA builders (GH #2187) already supply
the typed `SoilFertility` field between `SoilType` and `Irrigated`.
The declaration for GH #2281 describes the question's absence. The
usual GH #2471 rule for omitted columns would move this placeholder to
the end. Retain its position on evidenced ECVMA reads. Leave the typed
insertion path for physically missing columns intact, including the
2014–15 cluster coordinates. Check both new builds and cached slices.

### Phase 3 — verification (fill at task end)
- `food_audit._food_country`, `_normalized_area_spelling`, `_current_areas`, `valuation_support` — OK (anchored on §1, §2, §4): slices `current=` to food country, rejects missing/ambiguous countries and normalized label collisions, leaves valuation defaults and amounts unchanged.
- `metrology._fit_food._check_common_grain_pairing`, `_report_index` — OK (anchored on §1, §2, §4): refuses collapsed common-grain sums while allowing native multi-visit frames and uncollapsed single-visit frames.
- `absent_columns.site_b_absent_columns`, `null_read_audit.audit_declared_columns`, `Niger/_/absent_columns.yml` — OK (anchored on §1, §3, §4): suppresses Site B only on evidenced `not-asked` / `asked-not-distributed` `(country, table, column, wave)` cells, keeps arrival warnings and non-status `absent_columns.yml` warnings intact, moves 0 cache hashes.
