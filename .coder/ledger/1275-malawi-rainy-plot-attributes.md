# Prior-Art Ledger — Malawi 2024–25 rainy plots (#1275)

Search used ripgrep and git on `5d46293a5` with no GitNexus. Paths starting
with `M` refer to `lsms_library/countries/Malawi`. See also the #1831
Malawi plot, #1288 declared source and #1967 area ledgers.

## §1 Task

Add Module D answers for `Fallow`, `ErosionProtection` and `Irrigated` to
the existing 2024–25 `plot_features` rows. Keep plots with an answer but
no area. The producer has supplied no soil type or acquisition question
in the two D files. No change to earlier waves or dry-season coverage.

## §2 Existing machinery

| Symbol | Source at base | Role and tests | Decision |
|---|---|---|---|
| `build_plot_features` | `M/2024-25/_/plot_features.py:77` | Shared interview ownership and plot keys, tested in `test_gh1275_malawi_plot_features.py` | Extend the keyed reader to D |
| `_crop_2024_covers`, `_crop_2024_select` | `M/_/malawi.py:3562,3582` | Validate cover membership and remove the extra panel copy | Reuse on C and D |
| `plot_features_for_wave` | `M/_/malawi.py:1073` | Hectares, area derivation, nullable flags and the key join. See `test_gh1967_malawi.py` | Reuse without editing |
| `_OwnedWaveScope` | `lsms_library/country.py:563` | Checks the recipe and script against `M/_/data_scheme.yml:31`. See `test_gh1831_malawi_plot_features_leaf_enrollment.py` | Renew the reviewed 2024–25 script digest only |

## §3 Definitions and conventions

See `STANDING.md` §3, `CLAUDE.md` (Canonical Schema),
`lsms_library/data_info.yml:112,1003`, `M/_/data_scheme.yml:215` and
`M/_/CONTENTS.org:8860`. The 2024–25 agriculture questionnaire pp. 8–9
and both released dictionaries identify D14, D25a and D28a/b. Follow
the 2026-12-27 decision to count irrigation in either slot for this wave.

## §4 Invariants

Follow `STANDING.md` §4. Preserve the #1288 country source binding, explicit
file paths, the single Wave output, and the #1967 area provenance. Count
the 815 refresh interviews on IHS6 only. A plot key combines household,
garden and plot. The held C and D keys agree within each component and
are unique. Reject broken pairs before the helper can discard a record.

## §5 Reuse decision

Use the 2019–20 D14 and D25a mappings. Select a reported D28 system in
the new wave script before the shared helper compares it with rainfed
code 7. Preserve a blank pair. D29 is independent corroboration and D30
cannot fill an absent system. Keep the first-slot rule for earlier years.

## §6 Open questions

None for these three fields. Preserve the nine GPS zeros under R24(a).
Other #1275 producer questions remain separate.

### Phase 3 — verification

- Compared fresh isolated reads at `5d46293a5` with the script and build
  declaration at `1e7f8d654` and the final Make replay at `3ec16850e`.
  Checked imports, the six literal DVC sources, both released components,
  and the questionnaire, pp. 8–9. The 1,306 shared plot pairs agree on
  the fields compared. Each of the 21,654 delivered keys matches the
  independent reconstruction. D28 either-slot gives 209 positives, 61
  beyond a first-slot rule. The D29 response set matches all 209.
- Cold, warm, subset, singleton Feature and Make checks agree. Earlier
  waves and all 21,624 area records match the base. The 30 plots without
  area add 12 households, raising coverage from 11,004 to 11,016. The
  count increases at 12 previously represented households too. No change
  to farm size, yield or fertilizer rates. Whole-table sanity passes.
  A wave-only check still flags missing soil and tenure fields.
- `python -m pytest -n 1 --dist=loadfile --timeout=1200 --timeout-method=thread`
  on the #1275, #1288 and #1831 Malawi plot files plus #637 and #1967
  plot selectors gave 60 passes. An initial new read-count test failed
  because it omitted the second validation read of the panel cover.
  The test now requires all seven reads. No suite-wide run in this branch.
- The build declaration invalidates all 30 Malawi country keys and 30
  2024–25 wave keys at this base. Other years, other countries and
  shared build and import fingerprints are unchanged.
