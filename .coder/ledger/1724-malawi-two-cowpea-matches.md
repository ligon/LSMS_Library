# Malawi #1724 — Two historical cowpea inferences

Search used git and ripgrep at `5d46293a5`. See the ledgers
`1228-malawi-nseula.md` and `1724-malawi-crop-text-provenance.md`.
Paths below are relative to `lsms_library/countries/Malawi` unless noted.

## §1 Task

Apply the 2026-12-27 decision on two exact, normalised names for seasonal
crop code 48. Match eight 2010–11 own Module G lines and one 2016–17
cross-sectional line with a single eligible Module D text, for harvest and
planted seed. Preserve the marked source and enforce no broader identity.

## §2 Existing machinery

| Symbol | Source | Role and tests | Decision |
|---|---|---|---|
| `_normalise_unit_text`, `derive_cowpea_from_crop_text`, `_crop_text_labels` | `_/malawi.py:1530,1577,1601` | Exact names and code 48. See `tests/test_gh1228_malawi_cowpea_label.py` | Extend the registered rule |
| `module_d_other_crop_text`, `attach_module_d_text` | `_/malawi.py:1659`, called from `2016-17/_/{crop_production,plot_inputs}.py` | Complete key, one G48, one D row, one D48 and one text in the right slot | Reuse |
| `_harvest_block`, `_seed_block` | `_/malawi.py:2035,5087` | The same G line supplies both display labels and the crop-text witness | Pass the existing wave and household namespace to the rule |
| `_crop_pieces`, `inputs_cowpea_from_crop_text` | `_/malawi.py:3696,3803` | Replay the sale attachment and raw crop-text evidence. See `tests/test_malawi_sale_basis.py` and the #1228 tests | Reuse the former, pass the same scope through the latter |
| `CROP_TEXT_KEYS` | `_/malawi.py:1570`, `_/derivations.yml:1263,1366` | Existing registered derivations and seed payload guard | Retain both keys and update their assumptions |

## §3 Definitions

Follow `STANDING.md` §3, `CLAUDE.md` (Derived Values) and
`lsms_library/data_info.yml` (`production_obs`, `input_obs`, `Derivation`).
Use the exact names recorded in `_/CONTENTS.org` for #1228. In IHS3 the
evidence is the line's own G response. In IHS4 the D59 labels and form
(p. 17) corroborate vocabulary. The binding still comes from D20.

## §4 Invariants

Use `STANDING.md` §4. Keep the native crop code, recorded variety, quantity,
unit, condition, seed position, sale keys and any prior derivation. Require
the original one-line D20 evidence. IHS4 applies `cs-17-` only to the
cross-sectional half before the household ID walk. Test the other half,
other waves, other text columns, conflicting texts and ordinary codes.
Check for consolidation collisions and effects on sale attribution and
crop-specific price donors. Changing `malawi.py` invalidates Malawi caches.

## §5 Reuse decision

Stay inside the existing registration. Keep the shared English name list
and the single-text resolver unchanged. Neither the seed purchase nor a
household sale supplies the line's crop name. Reuse the existing unanimous
household label and derivation union for Farm-level sales.

## §6 Open questions

None for the two authorised cases. The 22 unresolved IHPS 2024 code-49
plots still require export and binding evidence under R41. Preserve the
remaining historical exclusions, including the 29 two-text plots.

### Phase 3 — verification

- Fresh isolated reads at `5d46293a5` and `f533321c6` checked G, H and I
  in both waves, plus IHS4 D20. Every target had a positive harvest and
  planting. The two derivation input counts rise from 234 and 302 to 242
  and 303. Harvest labels including Farm-level rise from 237 and 310 to
  245 and 311. Seed labels rise from 232 and 301 to 240 and 302.
- Matched 29 fingerprints of before and after projections, other waves
  and downstream values. The sale replay and basis metadata matched in
  both directions. At `5bbb1e90f`, Country and singleton Feature agree
  on all 197,008 harvest and 460,668 input rows. Separate source joins
  confirmed that all 22 unresolved 2024–25 G49 harvest and seed rows
  keep their earlier labels, with no text derivation.
- No change in diversity, gross crop revenue, seed kilograms, kilograms
  per unit or total harvest mass. Eight convertible IHS3 groups change
  crop label. The IHS4 line has no convertible mass. At threshold ten
  with cluster and national prices within wave, IHS3 estimated harvest
  value rises 2,521.29 MWK by crop, stays unchanged by crop and harvest
  condition and rises 1,110 MWK if donors use sale condition instead.
  There is no IHS4 change in any of these scenarios.
- Comparing all build keys shows 30 country and 180 wave keys changed,
  all for Malawi, with zero shared build or import changes. No global
  cache schema change.
- `python -m pytest -n 1 --dist=loadfile --timeout=1200 --timeout-method=thread`
  on the Malawi #1228, #1724 and #2457 files, #1457 Farm-level, #1190
  selected carrier and sale basis tests gave 448 passes. The #1228 test
  changes follow the measured increases above and retain the old
  exclusions outside the exact source and wave. No full suite here.
