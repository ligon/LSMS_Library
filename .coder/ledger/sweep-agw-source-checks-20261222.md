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
  6: 2, 41: 63, 42: 270, 43: 36, 113: 28, 172: 18. The printed post-harvest card has Bunch for 41-43,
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
Base `48660b937` against `1c8e7defb`: 0 of 572 `_table_cache_hash`, 0 of 2,398 `Wave._input_hash`,
0 of 47 `build_transforms_fingerprint`, 0 of 38 `framework_imports_fingerprint`. Control (one comment
line in Niger's `categorical_mapping.org`): 26 and 104, Niger only. The one
later commit changes this ledger only. No build is needed.

### Mutants
Each source mutant alters what the reader returns; each code mutant edits the clone. The 2134 and 2137
mutants were re-run after the review, and all were caught. Those for 2167 and 2191 ran at `9663e74f0`
and their files have not changed. Every source-reading test was failed by at least one.
- 2134: label 172 to Medium; a new label on factor code 31; 41 relabelled Bunch; one line recoded
  41 to 42; a synonym folding Zelela Small onto Bunch Small; the Quntal synonym removed.
- 2137: 128 labelled Panier; 100 recoded 55; a zero stock; 128 in the consumed unit; `native_units`
  returning Panier; `UML=128` added to the `u` table; a reader of `s16dq13a` in `niger.py` and in
  `data_info.yml`; one through `ehcvm.DISPOSITIONS`.
- 2167: 0 labelled NO; the zeros' form answer set to 2; a W1 form No set to Yes; a zero household's
  cover set to No; the W2 cover question reworded; the CSV changed; one form-only
  household missing from the form's own cover.
- 2191: one cover dropped; one cover under another EXTENSION; one Dosso cover added; one P2 food
  household emptied.

Changes that must not fail a test, and do not: the library respelling Centilitres, Mili Liter,
Box/Casa or Birchiko Small; a comment naming `s16dq13a` in `niger.py` or `data_info.yml`.

### Tests
At `1c8e7defb`: the four new files, 26 passed in 8 s; with no credentials, 7 passed and 19 skipped. At
`b52abd8f5`: 315 passed with `test_crop_disposition`, `test_no_build_input_in_contents_org`,
`test_provenance`, `test_wave_provenance` and `test_docs_coverage_hook`.

### Merge-tree
Clean against GitHub development `6b872f074` and `sweep/` agw-small-20261222 `6b5cef7a5`,
agw-ehcvm-malawi-20261221 `beb00a861`, crop-disposition-value-20261222 `a775d0b1a`,
agw-uganda-income-pointer-20261222 `28032d0c7`, framework-small-fu-20261222 `1c0216013`,
missing-code-followup-20261222 `dd37858dc`, crop-kg-step2-20261222 `1e1f7f3c0`,
burkina-pid-2285-20261222 `5cdd438f5`. The Burkina section first conflicted with crop-disposition-value, both appending at the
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
Which of the 2021-22 unit codes 41, 42, 43, 113 and 6 should take the shipped factor? 399 served
harvest lines, of which 378 have no usable physical weight (the issue's count).

Household's own kilograms per unit over the shipped factor for the same crop: median (quartiles), n.
In 2018-19 section 9 used the factor file's names.

| code | lines | printed card | 2018-19 | 2021-22 | recommendation |
|---|---|---|---|---|---|
| 41 | 63 | Bunch Small | 0.52 (0.31-0.64), 66 | 0.52 (0.31-1.17), 57 | option 3 |
| 42 | 270 | Bunch Medium | 0.38 (0.26-0.57), 162 | 0.51 (0.29-0.76), 262 | option 3 |
| 43 | 36 | Bunch Large | 0.58 (0.36-1.05), 78 | 0.31 (0.07-0.52), 36 | leave as is |
| 113 | 28 | Kunna Large | 0.41 (0.29-0.68), 146 | 0.77 (0.45-1.00), 21 | option 3 |
| 6 | 2 | Box/Casa | 1.02 (0.94-1.03), 12 | 1.72 (1.38-2.06), 2 | option 3, on the card alone |

Bananas, which are all of 41-43 here: 5.0 / 6.7 / 11.0 kg for 41 / 42 / 43 in 2018-19 and 5.0 / 8.9 /
6.0 in 2021-22, against factors of 9.6 / 17.5 / 19.1.

1. **Leave as is.** No factor, no cost.
2. **Accept the card, keyed on the 2021-22 code, and rename `u`.** Changes served kilograms and
   `crop_production`; one Ethiopia re-warm.
3. **Accept it in `harvest_kg` only, leaving `u` as recorded.** Same kilograms, no renamed unit, but
   needs a code-keyed alias in the factor table.

Recommendation: option 3 for 41, 42, 113 and 6 (363 lines), option 1 for 43 (36 lines). An earlier
draft recommended option 3 for all five and called the banana factors "about twice" the households'
figure. That holds for 41 and 42. For 43 the factor is about three times it in 2021-22, and the
median Large is lighter than the median Medium, so the data do not support the card there. The card
is the printed form; the label on the interviewers' tablets is not known. The photo album would
settle it. For 41 and 42 the factor is about twice the households' figure or more in both waves, a
question about the factor itself. Leave 172 and 5 out in every case.

---
### Phase 3 — verification
- Four test files — OK (anchored on §2): they call the library's own decoders and add none.
- Ethiopia `CONTENTS.org` — the 2026-12-21 rule against folding is narrowed, not dropped (§4, §6).
- Burkina Faso `CONTENTS.org` lines 687 and 3575 — CONTRADICTED by the held file; corrected in place.
- Uganda `CONTENTS.org` "acquisition question, open" — narrowed: the block is not in the held release,
  and no public release was found that carries it. Listing the archives is still to do.

### Draft PR body
Title: Source checks for five AgWelfare findings, and the Burkina 2021-22 price file

PR #2233 wrote these findings up. This adds the tests on the raw files and answers what could be
answered. No served value changes and no cache moves.

- **Ethiopia 2021-22 units.** Seven codes are named differently in section 9 and the factor file.
  The harvest questionnaire's printed card gives five of them (41-43, 113, 6) the factor file's name.
  Households' own weights fit that for 41 and 42 but not for 43. 172 is a real size conflict and 5 is
  unresolved. Addresses #2134: whether any of the five takes the shipped factor is a decision for the
  maintainer.
- **Niger 2021-22 stock units.** 128 and 100 stay unnamed. Tests pin them and check that the
  library's decoder and unit table give them no name. Resolves #2137.
- **Nigeria waves 1-2.** Tests pin the two screens' wording, coding, disagreements and the two zeros.
  Resolves #2167.
- **Niger 2014-15.** The 1,067 households are missing cover records, not unmatched keys: the
  passage-2 cover file has nothing from Dosso, Tahoua or Tillabéri. Resolves #2191.
- **Uganda 2018-19 labour.** No public release found has the missing block. Whether UBOS holds it is
  not known, and the release's own archives could not be listed. Addresses #2143.
- **Burkina Faso 2021-22.** Two notes said the price file is not held. It is, from catalog 6277
  (214,270 rows). See #2297.

🤖 Generated with [Claude Code](https://claude.com/claude-code)

### Draft closing comments
**#2137.** The questionnaire and the file's labels do not name 128 or 100, so both stay unresolved.
Elsewhere in the survey the food list uses the same numbers for Panier and Kg, while the price file uses
100 for grams. Those are recorded as candidates, not meanings. Tests now fail if the unlabelled codes or their counts change (128 on 10 records, 100 on 1),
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
regions. Why is still unknown; nothing held says. The notes say to keep these rows with a missing date. A test
separates a missing cover, an unmatched key and an empty food record.

### Draft narrowed body for #2143
Title: Uganda 2018-19: list the release archives for the missing plot-labour block

The 2018-19 agriculture questionnaire asks family labour days by member and plot, and hired days and
pay, at both visits. The held release has only the first visit's hiring block and `s3bq35b` from the
second. No public release was found that carries the rest: not in the World Bank dictionary for entry
3795, the survey's Basic Information Document, or the IHSN and UBOS catalogues.

**Remaining question:** do the download archives of entry 3795 hold a file that its dictionary does not
list? Listing them through the API failed (HTTP 400 and 500). The entry's page asks for a free login.

**To do:** log in, list the members of each archive (Stata, SPSS, CSV), and look for a labour roster or
fuller AGSEC3A and AGSEC3B. If there is none, close this with that listing. The same listing would show
which release our files came from: our record says v02, but `pov2018_19` is not held.

Settled: the reference seasons (3A is July to December 2017, 3B January to June 2018) and the coverage
note. Until this is answered, labour totals for this wave stay partial and the missing cells unobserved,
not zero. The maintainer has ruled that no request is sent to UBOS or the World Bank.

### Draft narrowed body for #2134
Title: Ethiopia 2021-22: should unit codes 41, 42, 43, 113 and 6 take the shipped factor?

Section 9 and `crop_cf_wave5` name seven unit codes differently, so their harvests take no shipped
factor. The post-harvest questionnaire's printed unit card gives five of them the factor file's name:
41-43 (Bunch Small / Medium / Large), 113 (Kunna Large) and 6 (Box/Casa), 399 harvest lines.

Households' own kilograms per unit over the shipped factor, median and number of lines:

| code | lines | 2018-19 | 2021-22 |
|---|---|---|---|
| 41 | 63 | 0.52 (66) | 0.52 (57) |
| 42 | 270 | 0.38 (162) | 0.51 (262) |
| 43 | 36 | 0.58 (78) | 0.31 (36) |
| 113 | 28 | 0.41 (146) | 0.77 (21) |
| 6 | 2 | 1.02 (12) | 1.72 (2) |

Decide which codes take the factor, and whether the served unit name changes. The recommendation is
to use the factor for 41, 42, 113 and 6 without renaming the unit, and to leave 43 as it is: there the
households' median Large is lighter than their median Medium. Options are in section 6 of
`.coder/ledger/sweep-agw-source-checks-20261222.md`.

172 (Sini Large against Sini Medium) and 5 (Centilitres against millilitres) stay unresolved without
the unit photographs.
