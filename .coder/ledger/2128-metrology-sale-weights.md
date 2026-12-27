# GH #2128 — harvest factors alongside a sale check

**Search tier used** — ripgrep and git history. GitNexus unavailable.
Searched for `measurements`, sale reports, `kg_label_ratio`,
`kg_used_off_label`, `kg_survey_off_label` and the two refusal records.

## §1 Task, restated

Let a reader of a fitted crop sale report request the weight diagnostics
for that same harvest. A sale in sacks can have an ordinary price while
the associated harvest has an implausible conversion per gram. Compare
the harvest against its own label. Keep the fitted price in the sale unit.

## §2 Existing machinery

| Symbol | Location | Purpose and coverage |
|---|---|---|
| `harvest_kg_factors` | `lsms_library/transformations.py` | Indexed factor, source, mass on label, ratio, separate survey check, candidates refused and reasons. Tested in `test_gh2128_used_factor_label_check.py` and `test_gh2216_off_label_factor.py`. |
| `_sale_rows` | `metrology/_fit_sales.py` | Only sale reports with complete keys. Prepends country when needed. All original key levels remain. |
| `Metrology.measurements` and `_identified` | `metrology/__init__.py` | Filter an attached report, compute sale-side checks and attach the fit ID. Tested in `test_gh2210_metrology_sales.py`. |
| `_subset` and `_lookup` | `metrology/_frames.py` and `metrology/__init__.py` | Filter report rows, then look up the catalogues in their own domains. No harvest join here. |

## §3 Definitions and conventions in force

- `STANDING.md` §§3–4 and `lsms_library/data_info.yml` under
  `crop_production`, especially `u` and `Unit_sold`.
- `harvest_kg_factors` return contract, GH #2128 and #2216. Only explicit
  masses can support the requested label comparison. Reported and shipped
  weights can be refused before another factor wins.
- The held-out sale check uses the native sale quantity and bill. See
  `docs/guide/metrology.md` and `tests/test_gh2210_metrology_sales.py`.

## §4 Invariants and assumptions

Accept the same table's factor frame only. Match on all named survey
levels, including the harvest unit if present, even when levels are in
another order. A single-country frame can lack the extra country level.
A pooled report needs country to distinguish identical local keys.
Unsold harvests and incomplete keys left out of a sale fit may remain in
the supplied factors. A missing selected sale or repeated key is an error.
No prices, holdouts, catalogue, serialized report or build fingerprint
may depend on these annotations. A missing comparison must stay missing.

## §5 Reuse decision

Read the existing columns directly from the caller's `harvest_kg_factors`
return. Add one post-lookup alignment step for crop sales. The survey
total flag stays distinct from the flag on the selected factor. No new
factor computation, threshold, estimator or fit format.

## §6 Open questions for the human

None. The optional `harvest_factors=` argument and unchanged defaults
were approved on 27 December 2026.

### Phase 3 — verification

- `_with_harvest_checks` and `Metrology.measurements` — OK (§§1–5).
  The alignment uses all the sale index levels. It keeps the underlying
  survey check separate, leaving its flag missing when the comparison was
  with a volume or an overriding declaration. The saved fit is unchanged.
- The four sale regression tests — OK (§4). They include a sale per sack
  with a refused harvest weight of 100 kg per gram, a retained factor of
  one for a 100 kg sack, two countries sharing local coordinates, missing
  and duplicate keys, a reversed index and a round trip through a fit file.
- Country checks on Uganda, Burkina Faso and Mali reproduced all 68,041
  reports. In a separate pooled run on 263,683 harvests, withholding every
  fifth household gave 12,989 sale comparisons. Checked the annotations
  against a separate full-key join, including filtered and reversed inputs.
  This compares measurements on a common key. We make no claim that a
  sale price identifies which harvest weight is correct.
- The Malawi guide example gave 5,187 held-out comparisons on 38,987
  sales. The API audit and 388 tests passed with no skips. The hash census
  against `5d46293a5` found no changes in 601 country and 2,578 wave entries,
  56 build fingerprints or 38 framework import fingerprints.
