# Prior-Art Ledger — asset ages and amounts (#2063, #2064, #2065)

Search tier used was ripgrep and Git history, including #1983, #2161,
#2248 and #2328. Source line numbers refer to development at 5d46293a5.
See STANDING.md §0 for the shared machinery.

## §1 Task, restated

Offer a row-level check on an already served `assets` frame for unusual
durations on items the household owns. Reconcile Malawi's inferred missing
amounts separately. No change to data, caches or automatic checks.

## §2 Existing machinery

| Symbol | Source | Role | Reuse |
|---|---|---|---|
| `Country.assets` and `Feature('assets')` | `lsms_library/data_info.yml:139` | Provide item rows | Consume the served rows |
| `food_acquired_u_code_leaks` | `lsms_library/diagnostics.py:652` | Precedent for an optional, table-specific audit | Use the same module |
| `missing_codes` | `lsms_library/missing_codes.py` and `tests/test_gh2161_census_code_values.py` | Source-level decisions on nonresponse | Preserve all decisions |

## §3 Definitions & conventions in force

- Elapsed years for the latest item in Niger, `Niger/_/CONTENTS.org:6024`
  and both 2018–19 questionnaires, S12_Avoirs. See also
  `Togo/_/CONTENTS.org:1843` and the 2021–22 household form pp. 64–65.
- Item age and the distinction between resale and acquisition amounts,
  `Malawi/_/CONTENTS.org:9105`, Module L in 2019–20 pp. 51–52 and
  2024–25 pp. 63–64. For tier B see the same notes at line 9231.

## §4 Invariants & assumptions

STANDING.md §4 applies. Malawi's 2024–25 refresh interviews appear once
under #1275. Togo can have repeated item keys. Preserve row position,
index levels including currency, and all original answers. The bands in
#1983 describe the four reviewed rounds only.

## §5 Reuse decision

Use the existing ownership rule and missing-code reader. A new opt-in
selection is needed because a general range check cannot identify the
reviewed rounds or separate the two bands without altering default reports.

## §6 Open questions for the human

Resolved on 2026-12-27. Retain all ages, report the two bands and keep
#2161 in force. The sources do not establish a replacement age, a top code
or a missing reason for the monetary entries.

### Phase 3 — verification

- `suspect_asset_ages` — OK (§§3–5). The cold build, repeat Country
  reads and pooled Feature returned 582,364 items. The selected rows
  match the sources on both routes by item key and multiplicity. Four
  resemble years and 19 are larger. One larger answer matches the
  purchase amount. No answer matches resale.
- `test_gh2064_asset_ages.py` — OK (§4). Synthetic tests cover duplicate
  keys, missing values, scope and both thresholds. The held-data test
  distinguishes the 18 cross-sectional from the two panel-only entries
  in Malawi 2024–25. All 112 focused tests passed including #1275, #2058,
  Nigeria's #2161 regression and the missing-code reader.
- Malawi amounts — OK (§§2–3). Native rereads recover the 49 values
  identified in the guide. Both public routes preserve the 588 other
  high answers on the original keys, including repeated keys.
