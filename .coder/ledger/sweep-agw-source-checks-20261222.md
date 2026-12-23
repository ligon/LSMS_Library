# Prior-Art Ledger — sweep/agw-source-checks-20261222 (issues 2134, 2137, 2143, 2167, 2191; a correction for 2297)

**Search tier used:** ripgrep + git (GitNexus not used: optional per CLAUDE.md, not indexed here).

Base: GitHub development `48660b937`. Tests and documentation only; no served value changes.

## §1 Task, restated
PR #2233 documented five AgWelfare source findings in the countries' `CONTENTS.org`. This adds the
regression tests on the raw files, checks the Ethiopian unit pairs against the printed unit cards,
answers whether the missing Uganda 2018-19 labour block was ever released, and corrects two
Burkina Faso passages that say the 2021-22 price file is not held.

## §2 Existing machinery
| symbol | path | what it does | tested? | decision |
|---|---|---|---|---|
| `_clean_unit_label` | `lsms_library/countries/Ethiopia/_/ethiopia.py` | folds unit spellings | yes | reuse, called by the test |
| `crop_conversion_factors` | same | shipped factors by crop and unit name | `tests/test_ethiopia_shipped_factors.py` | reuse |
| `harvest_kg_factors` | `lsms_library/transformations.py` | the crop kilogram ladder | yes | reuse |
| `native_units` | `lsms_library/crop_disposition.py` | serves an unlabelled code as `UML=<code>` | `tests/test_crop_disposition.py` | reuse |
| `Country._apply_categorical_mappings` | `lsms_library/country.py` | applies a country's `u` table | yes | reuse |

## §3 Definitions & conventions in force
- Source reads go through `get_dataframe` / `get_data_file` (CLAUDE.md, Data Access). The tests read
  with `missing_codes=False`, so a decode decision cannot move a source fact.
- `requires_s3` mark: `tests/conftest.py`.
- Provenance fields: CLAUDE.md, "Wave provenance". `SOURCE.org` is not edited.

## §4 Invariants & idiosyncrasies (from each `CONTENTS.org`)
- Ethiopia: the shipped factor matches on the cleaned unit NAME, not the code; 2013-14 has Zelela
  and Bunch as two units.
- Niger: s16d repeats records, so exact duplicates are dropped first; ECVMA households are keyed on
  (GRAPPE, MENAGE, EXTENSION).
- Nigeria: post-planting and post-harvest rounds; both screens are post-planting, on two forms.
- Uganda: 2018-19 has two visits (3A, 3B) and serves visit-A hired days only.
- Burkina Faso: 2021-22 holds two catalog entries, 6224 in `Panel` and 6277 in `Cross_Section`.

## §5 Reuse decision
| quantity | decision | reason |
|---|---|---|
| unit names, factors, `u` mapping | reuse | §2; the tests call the library's own functions |
| counts and label comparisons | new, in the tests | facts about the raw files; nothing computes them |

### Measurements (raw files, node n0226, 2026-12-22)
- **2134.** 62 shared codes, 7 named differently after cleaning. Positive section 9 lines: 5: 1,
  6: 2, 41: 63, 42: 270, 43: 36, 113: 28, 172: 18. The post-harvest card prints Bunch for 41-43,
  Large for 113, Box/Casa for 6, and neither 172 nor 5.  On served 2021-22 `crop_production`, 0 of
  418 harvest lines in the seven names take a shipped factor (417 `none`, 1 `metric`).
- **2137.** 8,903 distinct records, 4,407 positive stocks; unlabelled 128 on 10 and 100 on 1. The
  other four s16d unit questions have no unlabelled code.
- **2191.** 1,067 food-only households: all have their full key in the P1 cover, none meets a P2
  cover under another EXTENSION. They are every positive-P2-food household of Dosso (364),
  Tahoua (407) and Tillabéri (296), regions with no P2 cover record.
- **2167.** W1 of 3,299: 3,062 yes/yes, 69 no/no, 31 no/yes, 13 yes/no (cover/form), 124 with a
  blank. W2: 3,112 on the form, 3,091 of them on the household cover (the other 21
  only on the agriculture form's own cover, which has no `ag1`): 2,930 / 23 / 0 / 134, 2 yes/zero,
  2 yes/blank.
- **2143.** Catalog 3795's dictionary: 109 files, no labour roster, AGSEC3A 6,073 x 37 and AGSEC3B
  6,134 x 33, as held. Evidence and limits in Uganda `CONTENTS.org`.
- **2297.** `Cross_Section/ehcvm_prix_bfa2021.dta`: 214,270 x 28, catalog 6277.

### Hashes
Base `48660b937` against `9663e74f0`: 0 of 572 `_table_cache_hash`, 0 of 2,398 `Wave._input_hash`,
0 of 47 `build_transforms_fingerprint`, 0 of 38 `framework_imports_fingerprint`. Control (one comment
line in Niger's `categorical_mapping.org`): 26 and 104, Niger only. The one
later commit changes this ledger only. No build is needed.

### Mutants
Each source mutant alters what the reader returns; each code mutant edits the clone. All 26 made at
least one test fail, and every source-reading test was failed by at least one.
- 2134: label 172 to Medium; a new label on factor code 31; 41 relabelled Bunch; one line recoded
  41 to 42; a synonym folding Zelela Small onto Bunch Small, and the reverse; the Quntal synonym
  removed.
- 2137: 128 labelled Panier; 100 recoded 55; a zero stock; 128 in the consumed unit; `native_units`
  returning Panier; `UML=128` added to the `u` table; a new Niger reader of `s16dq13`; one
  through `ehcvm.DISPOSITIONS`.
- 2167: 0 labelled NO; the zeros' form answer set to 2; a W1 form No set to Yes; a zero household's
  cover set to No; the W2 cover question reworded; the CSV changed; one form-only
  household missing from the form's own cover.
- 2191: one cover dropped; one cover under another EXTENSION; one Dosso cover added; one P2 food
  household emptied.

### Tests
At `9663e74f0`: the four new files, 24 passed in 6 s; with no credentials, 6 passed and 18 skipped. At
`b52abd8f5`: 315 passed with `test_crop_disposition`, `test_no_build_input_in_contents_org`,
`test_provenance`, `test_wave_provenance` and `test_docs_coverage_hook`.

### Merge-tree
Clean against development `74f8754e3` and `sweep/` agw-ehcvm-malawi-20261221 `9707be52f`,
crop-disposition-value-20261222 `1ffd0b95e`, agw-uganda-income-pointer-20261222 `3ed994d80`,
framework-small-fu-20261222 `1c0216013`, missing-code-followup-20261222 `64903ca77`,
crop-kg-step2-20261222 `1e1f7f3c0`, burkina-pid-2285-20261222 `5cdd438f5`, agw-small-20261222
`6b5cef7a5`. The Burkina section first conflicted with crop-disposition-value, both appending at the
end of `CONTENTS.org`; it was moved beside the section it corrects.

### Not verified
- The member lists of catalog 3795's download archives (HTTP 400 and 500), and v01's files.
- Which release our Uganda 2018-19 files came from: `SOURCE.org` says v02, but `pov2018_19` is not held.
- `STATUS.org` mentions a 2026-12-21 recovery finding for 2143; no file with it was found.
- Whether 6277's price file equals 6224's: 6224's is not held.
- The meaning of Niger's 128 and 100, and why three regions lack a second cover.
- The served branch of the Niger stock test has run on made-up frames only; no country's served
  `crop_disposition` checked (Mali) has an unlabelled code.

## §6 Open question for the maintainer (issue 2134)
Should 2021-22 harvests in unit codes 41, 42, 43, 113 and 6 take the shipped factor?
399 served harvest lines, of which 378 have no usable physical weight (the issue's count). Codes
41-43 are nearly all bananas.
1. **Leave as is.** They stay without a shipped factor. No cost.
2. **Accept the harvest card for these five, keyed on the 2021-22 code.** The instrument's own card
   and the two earlier waves name the factor file's unit. Cost: served harvest kilograms for those
   rows and, if the served `u` is renamed, `crop_production`; one Ethiopia re-warm. The banana
   factors are about twice the households' own estimates, in 2018-19 as well.
3. **Accept it in `harvest_kg` only, leaving `u` as recorded.** Same kilograms, no renamed unit, but
   needs a code-keyed alias in the factor table.
Recommendation: 3. The label stays what the file says and the factor rests on the card. Leave 172
and 5 out in every case.

---
### Phase 3 — verification
- Four test files — OK (anchored on §2): they call the library's own decoders and add none.
- Ethiopia `CONTENTS.org` — the 2026-12-21 rule against folding is narrowed, not dropped (§4, §6).
- Burkina Faso `CONTENTS.org` lines 687 and 3575 — CONTRADICTED by the held file; corrected in place.
- Uganda `CONTENTS.org` "acquisition question, open" — answered, with its limits.

### Draft PR body
Title: Source checks for five AgWelfare findings, and the Burkina 2021-22 price file

PR #2233 wrote these findings up. This adds the tests on the raw files and answers what could be
answered. No served value changes and no cache moves.

- **Ethiopia 2021-22 units.** Seven codes are named differently in section 9 and the factor file.
  The harvest questionnaire's own card settles five of them (41-43, 113, 6) in the factor file's
  favour. 172 is a real size conflict and 5 is unresolved. Addresses #2134: whether the five take the
  shipped factor is a decision for the maintainer.
- **Niger 2021-22 stock units.** 128 and 100 stay unnamed. Tests pin them and check that the
  library's decoder and unit table give them no name. Resolves #2137.
- **Nigeria waves 1-2.** Tests pin the two screens' wording, coding, disagreements and the two zeros.
  Resolves #2167.
- **Niger 2014-15.** The 1,067 households are missing cover records, not unmatched keys: the
  passage-2 cover file has nothing from Dosso, Tahoua or Tillabéri. Resolves #2191.
- **Uganda 2018-19 labour.** No public release found has the missing block. Whether UBOS holds it is
  not known. Resolves #2143.
- **Burkina Faso 2021-22.** Two notes said the price file is not held. It is, from catalog 6277
  (214,270 rows). See #2297.

🤖 Generated with [Claude Code](https://claude.com/claude-code)

### Draft closing comments
**#2137.** The questionnaire and the file's labels do not name 128 or 100, so both stay unresolved.
The survey's food list uses the same numbers for Panier and Kg; that is recorded as a candidate, not a
meaning. Tests now fail if the unlabelled codes or their counts change (128 on 10 records, 100 on 1),
or if the library's decoder or Niger's unit table gives them a name. No Niger table serves stock yet;
when one does, the same test checks its rows.

**#2167.** The Nigeria notes keep the two questions apart, with their wording and reference periods.
Tests pin the coding, the 31 and 13 disagreements in wave 1, and the two unlabelled zeros in wave 2.
Wave 2 also has 134 households with a yes on the cover and a no on the agriculture form, none the
reverse, and 21 that are only on the agriculture form's
own cover, which does not ask the cover question.

**#2191.** There is no second household date source. All 1,067 households are in the first cover under
the same key, so their second cover record is missing rather than mismatched. They are every household
with passage-2 food in Dosso, Tahoua and Tillabéri, and the second cover file has no record from those
regions. Nothing held says why. The notes say to keep these rows with a missing date. A test
separates a missing cover, an unmatched key and an empty food record.

**#2143.** We found no public release with the family-labour days or the rest of the visit-B hiring
block. The World Bank dictionary for this entry lists the same truncated files, and the survey's Basic
Information Document lists no labour roster. We could not read the member lists of the download
archives. Whether UBOS holds the block unreleased only UBOS can say, and we are not sending a
request. The same document gives the seasons, as already recorded under #2151: 3A is July to December 2017 and 3B January to June
2018. Labour totals for this wave remain partial.

### Draft narrowed body for #2134
Title: Ethiopia 2021-22: should five unit codes take the shipped factor their questionnaire card supports?

Section 9 and `crop_cf_wave5` name seven unit codes differently. The post-harvest questionnaire's unit
card agrees with the factor file on 41-43 (Bunch Small / Medium / Large), 113 (Kunna Large) and 6
(Box/Casa), 399 harvest lines. Today they take no shipped factor. Decide whether they should, and
whether the served unit name changes (options in `.coder/ledger/sweep-agw-source-checks-20261222.md`,
section 6). 172 (Sini Large against Sini Medium) and 5 (Centilitres against millilitres) stay
unresolved without the unit photographs.
