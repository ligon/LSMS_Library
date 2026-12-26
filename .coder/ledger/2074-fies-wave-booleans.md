# Prior-Art Ledger — #2074 · EHCVM Wave food_security

2026-12-16 · ripgrep + git floor, development dbc727c02. Inherits [STANDING.md](STANDING.md).

## §1 Task, restated

Make the eight answers in `Country(c)[w].food_security()` agree with the
declared booleans on a fresh build, a cache hit and a cache bypass. This covers
Benin, Côte d’Ivoire, Mali, Senegal and Togo in both EHCVM rounds. Keep the
existing score, native source access and Country and Feature results.

## §2 Existing machinery

| Symbol | Path and line at base | Role and coverage | Decision |
| --- | --- | --- | --- |
| `food_security` | `lsms_library/countries/{country}/{wave}/_/mapping.py`, earlier/later lines Benin 184/227, CotedIvoire 148/184, Mali 434/280, Senegal 352/285, Togo 233/147 | Builds the eight columns used for scoring. The 2021 wave tests for Benin, Côte d’Ivoire and Togo check yes counts. | Reuse these exact items for the public columns. |
| `food_security`, `_to_fies_bool` pattern | Burkina_Faso 2018–19 `_/mapping.py:231–243`, Niger 2021–22 `_/mapping.py:105–108` | Nullable boolean item columns in sibling instruments. | Reuse dtype convention. |
| `to_parquet` | `lsms_library/local_tools.py:4355,4421–4444` | Can stringify untyped object columns. | Test the actual cache round trip. |
| `_input_hash`, `_table_cache_hash` | `lsms_library/country.py:2190,6137` | Hashes include the wave mapping module. | Check upgrade of old wave and country caches. |
| `_coerce_to_boolean` | `lsms_library/country.py:12153` | Restores booleans at the country layer. | Keep unchanged. |
| Senegal source checks | `tests/test_gh1500_senegal_missing_food_unit.py:311,343` | Pin the entire 2021–22 mapping and the 2018–19 source outside `food_acquired`, including imports (#1975). | Keep both boundaries and verify the two FIES edits against development before updating the digests. |

## §3 Definitions & conventions in force

- Public access follows `docs/guide/country.md`, “Accessing a Single Wave”, and
  `STANDING.md` §3. The country `_/data_scheme.yml` entries for `food_security`
  begin at Benin 72, CotedIvoire 45, Mali 44, Senegal 39 and Togo 82.
- The eight responses in order and the exclusions of the frequency follow-ups
  are specified in each wave’s `_/data_info.yml` under `food_security`. See in
  particular Mali 2018–19 lines 27–38 and Togo 2018 lines 329–345.

## §4 Invariants & assumptions

- Per `STANDING.md` §4 and the hooks in §2, preserve household and wave keys,
  including Côte d’Ivoire 2021–22’s exclusion of unkeyed blank forms and
  Benin’s separate country-level panel links. Togo’s earlier wave is `2018`.
- Count affirmative responses among answered items. A row with no binary
  answer has a missing score. “Refus” and “Ne sait pas” are missing items.
  In Côte d’Ivoire 2018–19, Stata tags .c and .b carry those meanings.
  A partial score of zero differs from a wholly unanswered form (#2075).
- The Country all-empty filter (`country.py:5849`) is independent of the direct
  Wave access being corrected. Keep all Wave rows currently returned.

## §5 Reuse decision

| Quantity | Decision | Reason |
| --- | --- | --- |
| Answer columns | Extend the ten existing hooks | Store the same answers used for scoring as pandas nullable booleans before the cache writer sees them. |
| Score and nonresponse | Reuse | Every hook already counts the yes answers and handles wholly missing rows. |
| Public cache regression | New focused test | Existing count tests miss the direct Wave equality test after a parquet read. |

## §6 Open questions for the human

None for this correction. Visibility of the number of answered questions is separate (#2075).

### Phase 3 — verification

- Ten `food_security` hooks — OK (§§2–5). The score calculation is unchanged.
  Across both rounds in each country, all 81,651 Wave keys and scores agreed
  with the pre-change build. The items match 261,071 yes, 387,718 no and
  4,419 missing responses from the source. All 81,565 Country and Feature
  rows matched the earlier results exactly, including dtypes and order.
- `test_wave_fies_answers_and_score_survive_cache` — OK (§§2–5). The ten
  synthetic cases failed on the original cache path and passed on the
  first write, warm read and cache bypass after the fix. A separate private
  migration check exercised ten pre-change Wave and five Country parquets
  with valid old stamps. All were stale on entry and fresh after rebuilding.
- Existing cache inputs — OK (§4). The whole mapping module participates in
  each wave fingerprint. In the five countries 166 registered Wave and
  113 Country fingerprints changed. The 47 checked Wave fingerprints in
  the six untouched rounds stayed identical. The two-phase feature audit
  retained the same three warnings about Mali sample strata and pooled
  population coverage.
- Senegal source checks — OK (§2). Starting with development `80741e5f9`,
  replacing one sentence in `food_security` and inserting
  `df[items.columns] = items.astype('boolean')` before the score assignment
  reproduced both mapping files byte for byte. Both `food_acquired` hooks,
  wave YAML files, the country scheme and crosswalks were unchanged.
  The two updated digests rejected 12 single changes, including changes to
  the 2018–19 near-zero bound and the 2021–22 salt quantity. All 63 focused
  tests for #1500, #2074 and #2077 passed.
