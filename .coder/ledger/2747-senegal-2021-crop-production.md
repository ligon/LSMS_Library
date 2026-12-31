# #2747 — Senegal crop production in 2021–22

This ledger inherits [STANDING.md](STANDING.md). Reviewed with git, ctags and
ripgrep. Paths below are relative to `lsms_library/` unless stated otherwise.

## §1 Task and impact

Build the EHCVM-2 harvest and sale table and assemble both Senegal waves.
The 2026-12-31 ruling on #2747 extends #1437 to eligible finished blanks,
preserves harvest-to-date, and requires #1436 conditions and survey kg.
Keep the 2018–19 producer and shared framework intact. The optional kg
columns in `countries/Senegal/_/data_scheme.yml` cause a Senegal-wide cache
refresh. The new 16D dependency must be visible to the wave fingerprint.

The 2026-12-31 review of `a3f68de584` covers intact numeric 16D inputs,
current wave evidence for refusals, disclosure of the unit comparison
and safe diagnostics. Search tier for this repair was ripgrep and git.
The coordinator owns the shared assumed-fresh panel read separately.

## §2 Existing machinery

| Symbol or precedent | Source | Existing test |
|---|---|---|
| `crop_condition_codes`, `served_unit_labels` | `ehcvm.py:247,483` | `test_ehcvm_crop_production_condition.py`, `test_benin_2021_wave.py` |
| `hh_crop_records`, `is_crop_sale`, `derive_hh_crop_sale_attachment` | `ehcvm.py:1802–1855` | `test_benin_2021_wave.py` |
| `stamp_harvest_to_date`, `harvest_totals`, `derive_hh_crop_harvest_total` | `ehcvm.py:1892–2011` | `test_benin_2021_wave.py`, `test_gh2161_disposition_refusal.py` |
| `union_keys`, `call_inputs` | `derivations.py:201,780` | `test_derivations.py` |
| `decode`, `native`, `apply_on_read` | `missing_codes.py:900,1070,1251` | `test_missing_codes.py` |
| Curated decisions by file and field | `tests/test_gh1983_review_fixes.py` (repo root), `_shipped`, `_check_curated_file` | Check the six 2021–22 16D code sets in §6 and keep exact file spelling. The shared count rises from 247 to 253 because both sold kg codes belong to one decision. |
| `derive_survey_kg_estimate`, `derive_sold_kg_estimate` | `countries/Burkina_Faso/2021-22/_/mapping.py:646–664` | `test_burkina_faso_2021_crop_kg.py` |
| `harvest_kg_factors`, `harvest_kg` | `transformations.py:7337,8055` | `test_crop_survey_kg.py` |
| Pre-walk concatenation and declared-wave refusal | `countries/Senegal/_/plot_features.py` | `test_senegal_plot_concatenator_refusal.py` |
| `scan_script_data_refs` and `Wave._input_hash` | `local_tools.py:4133`, `country.py:2638` | Add the 16C and 16D literal check to the #2747 tests |
| `Wave.grab_data` and `Wave._fresh_script_parquet` | `country.py:3117–3216,3716–3777` | `test_gh2079_script_wave_stamp.py` |
| Full mapping and scheme digests | `tests/test_gh1500_senegal_missing_food_unit.py:311–379` (repo root) | `test_live_yaml_and_2021_binding_remain_source_exact` |

## §3 Definitions in force

- `data_info.yml:2879–2899` names Senegal 2021–22 as one-to-one. Its
  `condition_native` is NA. Code 3 means shell not applicable, whereas
  2018–19 folds Décortiqué into shelled and keeps the native label.
- `data_info.yml:3103–3169,3233–3270` defines line totals in kilograms.
  Keep real extreme values and mask zero beside a positive quantity.
  Retain the window of a partial harvest. Sold kg belongs to its sale.
- #824 option (d) and #1437 place a household-crop answer on its single
  line or once at Farm-level. Use only one unit for a derived total.
  #2161 forbids summing past a decoded operand.
- Senegal CONTENTS on #2425 describes pre-walk household keys in **wave**
  files. The ordinary country build walks before aggregation. The explicit
  Make concatenator combines raw wave keys, and the framework finalizes a
  copy before promotion (`country.py:11869–11896,11931–11964`). Check for a
  single rename and sample join at the API boundary. #1287 concerns refusal
  of missing declared waves.

## §4 Invariants from the held release

- Use the 16C crop dictionary for both sources. 16D omits labels in the
  53–60 range. Strip the leading numeral from numbered labels. The two
  units numbered 19 are Charette in 16C and Autre (à préciser) in 16D.
  The latter answer is 21 in 16C. Two multi-part other-unit totals have
  different specifications. Never treat that as one unit.
- Two conflicting 16D pairs have recorded harvest and no sale. Check
  conflicts separately among eligible dispositions and among sale records.
- Preserve all eight native amounts on Récolte nulle. Of its 319 blank
  quantities, five have a unit and two have a kg entry.
- A recorded 16C quantity always wins. For the 1,299 finished single-line
  controls in the same unit, dispositions agree exactly on 551. Label the
  derived answers and retain the raw evidence. Never split a sale or total.
- With no mask hit, `missing_codes.decode` can return its argument
  (`missing_codes.py:913–914,993–995`). Invented 16D inputs reproduced
  overwritten numeric units and a spurious unit-19 dictionary error.
  A masked control kept its numeric codes. All four `*_autre` comparisons
  must keep write-ins private.
- A cold Make run left a current country file covering both waves and
  neither live wave file. The old refusal check requested the missing path
  and accepted matching counts from an obsolete synthetic file.

## §5 Reuse decisions

Reuse the shared helpers above, Senegal's existing household formatting
and the wave condition table. Extend input selection to reuse the producer's
eligibility and return original answers under `call_inputs`. Keep the short
kg rules local because each country's missing codes and source bindings
differ. The shared sale helper transports three columns, so attach kg
only on its placed sale rows. Use the existing key union for every overlap.

Detach the decoded 16D view only when it aliases the stored frame. Reuse
the public Wave loader for refusal metadata, independently of the five
refused pairs in the source comparison. Keep the #1500 full-file guard
after checking the pre-#2747 prefix and the unchanged scheme.

## §6 Decisions confirmed

Read 9999 as missing in the four disposition amounts, sale revenue and
sold kg. Mask 999999 only in sold kg. Apply the #2161 refusal and register
it at zero rows. Use the #2336 decoded selection and raw disclosure pattern.

[The published #2747 comment](https://github.com/ligon/LSMS_Library/issues/2747#issuecomment-8241781578)
authorizes disposition totals, harvest windows, the condition fold,
sale attachment and survey kg. The two more specific decisions came in
the subsequent maintainer review at 03:40 UTC on 2026-12-31.
The maintainer answered “Yes, use the field-specific masks and document
them” and “Yes, preserve all recorded kg and derive the 333 unambiguous
totals”. A kilogram answer on any 16C line counts as recorded harvest,
as in the #2015 harvest flags
in Mali's and Burkina Faso's 2021–22 mapping files. The two incompatible
other-unit pairs also stay out. No decisions remain open.

### Phase 3 — original implementation verification

- `_crop_source`, `crop_harvest_lines`, `crop_disposition_records`,
  `crop_labels`, `unit_labels` and `_conditions` — OK (anchored on §§2–4).
  Tests verify both source references, the two unit dictionaries, the
  three condition codes and pre-walk keys.
- `harvest_dispositions`, `_same_other_unit`, `crop_sales` and
  `derive_crop_kg_estimate` — OK (anchored on §§3–6). Eligibility checks
  precede shared placement. Keyed tests recover 333 totals, 1,472 sales
  and all reported harvest kg under the approved zero rule.
- `_stamp`, `_check_conservation` and the six inputs callables — OK
  (anchored on §§2–6). The checks cover 179 partial harvests, five
  refusals, overlaps, original answers and both waves through Feature.
- The targeted suite passed 646 source-free and 16 held-data checks.
  The strict API audit passed. The separate #1500 source guard requires
  review of the appended 2021–22 crop helpers and crop scheme changes.
  The 2018–19 mapping and both waves' food hooks are unchanged.

### Integration with #1500 and #2210

The pre-#2747 guard failed on the additional 16C and 16D helpers. The old
2021–22 mapping is an exact byte prefix. The scheme is unchanged on both
sides of the crop_production section. The #1500 guard still checks the
full mapping, the entire scheme after stripping only the verified
Unit_sold block, and the explicit #2210 sale-unit declaration after both
sale amounts. Both food bindings are unchanged.

### Phase 3 — review repair verification

- `crop_disposition_records` — OK (§§2, 4–5). Both unmasked synthetic
  cases failed before the copy. Listed, other and masked controls now
  keep all stored columns and numeric codes. A deliberately wrong label
  still raises. Both zero and positive recorded kg veto a second total.
- `_wave_refusals` — OK (§§2, 4–5). Synthetic producers built once on a
  miss, forced once on a wrong stamp and served the next hit. On held
  data the Wave loader recovered both an absent file and a previous
  input stamp alongside a valid Make country file. Wave reports 13 coded
  candidates and five refusals, all single-line and none Farm-level.
  The independent source check recovered the five refused pairs exactly.
- `_compare` and the held tests — OK (§§3–6). Key checks report counts
  and sanity checks report names. Country and Feature agree on all
  15,135 keys and nine shared fields. The optional harvest month is
  empty in Country and omitted in Feature. The six registry entries
  name their input columns and the two disposition entries also name
  the private comparison fields. No write-in column is returned.
- #1500 — OK (§§1–2, 5). All 21,594 pre-#2747 bytes are the exact mapping
  prefix. Only the expected mapping digest changed from `a3f68de584`.
  Compared with that revision the repair moves all 20 country hashes,
  16 of 16 active 2021–22 wave hashes and zero of 20 in 2018–19.
  Build-transform and framework import fingerprints are unchanged.
- The #2747, #1500 and #1966 selection passed 74 checks with six held
  cases skipped. The private Senegal selection passed all 16, including
  those six, after both Make and ordinary builds. The six also passed
  under `LSMS_NO_CACHE=1`. Strict API audit and whitespace checks passed.
  The shared assumed-fresh read remains a separate review.
