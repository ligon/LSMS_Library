# Prior-Art Ledger — GH #2280 (Disjunction & Age-Threshold Derivation Census)

> Per-task ledger for GH `#2280` (*Should a served disjunction of answers
> (`SOB_work`, `working_age` from age) be a registered derivation?*).
> Inherits `.coder/ledger/STANDING.md`, `AGENTS.md`, `lsms_library/data_info.yml`,
> and `.coder/ledger/sweep-agw-uganda-20261221.md` (especially §6 Q7).

## §1 Task, restated

Audit every country in the corpus (38 catalog countries; 49 directories under
`countries_root()`) to determine how served boolean activity flags (`farm_work`,
`SOB_work`, `wage_work`) and `working_age` in `people_last7days`, plus
analogous boolean/status constructions in `labor` and sibling tables, are built
and whether they are registered in `derivations.yml`. Produce:

1. An unimported, read-only diagnostic module
   `lsms_library/_disjunction_derivation_audit.py` that no library
   module imports.
2. A manual inventory of `people_last7days` (14 countries) and `labor` (9
   countries), read at `76e7d1a32`. The tests check that it lists every country
   that declares either table, and six of its constructions against the live
   source by AST. The remaining entries are a reading, and the tests cannot tell
   when one goes stale.
3. Held-data empirical sizing on `Uganda` (all 8 waves `2005-06`..`2019-20`) and
   `Togo` (`2018`, `2021-22`).
4. Quantitative cache-cost, schema, sparsity, and `derivation_inputs()`
   comparison of **Option 1** (register derivation keys) vs **Option 2**
   (explicit doctrinal exemption paired with strict 3-valued Kleene OR).
5. Offline tests on invented rows, static checks and counts from held data in `tests/test_gh2280_disjunction_derivations_census.py`.

## §2 Existing machinery & prior art

- `lsms_library/derivations.py`: derived-values contract (4 precepts: exact raw
  input retrieval via `Country.derivation_inputs`, persistent `Derivation`
  column, YAML registry in `countries/<C>/_/derivations.yml` or framework
  `lsms_library/derivations.yml`, one construction per parquet). Notably,
  `union_keys_by_group` (`lsms_library/derivations.py:242`) relies on
  `Derivation` being **SPARSE** (null on un-derived rows).
- `lsms_library/data_info.yml` (`Columns: people_last7days` & `labor`):
  declares `farm_work`, `SOB_work`, `wage_work`, `working_age` as optional
  `bool` (GH #2184) and `working_age` as *"eligible for this country's module
  (an age cutoff or the instrument's own skip)"*.
- `lsms_library/countries/Uganda/_/uganda.py` (`PEOPLE_LAST7DAYS_SOURCES`,
  `_any_yes`, `_stated_ages`, `people_last7days_for_wave`): Kleene 3-valued OR
  for `SOB_work` (`Q6 | Q8`) in 2009-10..2019-20 (1:1 `hh7q4` in 2005-06);
  `working_age` from GSEC2 stated age (`>= 5` through 2011-12, `>= 10` from
  2013-14; U14 age-99 rule in 2011-12).
- `lsms_library/countries/Malawi/_/malawi.py` (`_sum_cols`, `_dummy_from_hours`,
  `derive_partial_sum_hours`, `_people_last7days_block`): registers
  `Malawi::people_last7days::partial-sum-hours` for `[farm_hrs, SB_hrs,
  wage_hrs]` only; uses explicit 3-valued Kleene OR for `wage_work`
  (`hh_e11` OR `hh_e10`), but derives modern-wave `farm_work` (`hh_e07a/b/c`)
  and `SOB_work` (`hh_e08/09`) through `_dummy_from_hours(_sum_cols(...))`,
  so `(0, NA)` gives `False` where a Kleene OR gives `<NA>`. Malawi documents
  this: `CONTENTS.org` says each activity sums "the answered activities only" and
  "A skipped question permits a partial sum".
- `lsms_library/countries/Nigeria/_/nigeria.py` (`_either01`,
  `people_last7days_from_s3q`, `people_last7days_from_s4aq`): uses 3-valued
  Kleene OR `_either01` for W5 `farm_work` (`s4aq10 | s4aq11`) and `SOB_work`
  (`s4aq6 | s4aq8`), but overwrites all three flags to `False` when
  `working_age == 0` (`notwa` block).
- `lsms_library/_ehcvm_employment_screens.py`, `lsms_library/ehcvm_employee_pay.py`,
  and country `*_employee_pay.py` / `tanzania_pay.py`: `Malawi::labor::wage-job`
  registers the 4-way disjunction `employee = screen==1 | employer.notna() |
  pay>0 | other>0`, while `Ethiopia/_/ethiopia_employee_pay.py` applies the
  identical 4-way disjunction unregistered.

## §3 Country idiosyncrasies named (from `_/CONTENTS.org`)

- **`Uganda/_/CONTENTS.org` (lines 10357–10424, 11335–11414)**:
  - `people_last7days` switched to person-level 7-day work under GH #2183
    (household counts moved to `members_present_last7days`).
  - `SOB_work` = Q6 OR Q8 (`True` if either Yes, `False` only if both No, `NA`
    otherwise) in 2009-10..2019-20; 2005-06 reads single `hh7q4`. Unregistered
    pending `#2280`.
  - `working_age` uses GSEC2 stated age (`>= 5` through 2011-12, `>= 10` from
    2013-14; 2011-12 U14 age-99 -> NA on 4 people; differs from
    `household_roster.Age` on 28 rows where birth date supplies age).
  - 2013-14 `GSEC8_1` carries 2,872 rows aged 5–9 (2,866 all-blank, 6 answered).
  - 2018-19 `GSEC8` omits all members under 16 (GH #2278: 3,087 aged 10–15 +
    165 aged 16+ = 3,252 roster members >= 10 absent across all 108 held files).
  - 14 all-blank rows with unknown age are dropped by `_finalize_result`'s
    `dropna(how='all')` (99,592 built -> 99,578 served).
- **`Togo/_/CONTENTS.org` (lines 1038–1039, 2092–2123)**:
  - 2018 `s04` holds members 5+ (`25,282` rows, including 2 people absent from
    `s01` roster); 2021-22 `s04a` holds all `28,815` roster members (`3,939`
    all-blank rows).
  - `working_age` tests `household_roster` age `>= 6` (`mapping.roster_age`,
    since 2026-12-23), whereas EHCVM Section 4A actually interviews ages 5+.

## §4 Summary of empirical & static findings

1. **Corpus scope**: 38 catalog countries (640 declared `(country, table)`
   pairs; 11 non-catalog directories hold no `data_scheme.yml`). 14 countries
   declare `people_last7days` (406 total tables across those 14 countries);
   9 countries declare `labor`.
2. **Disjunctions in `people_last7days`**: Only **3 of 14** countries use
   multi-question boolean disjunctions:
   - `Uganda` (7 waves `2009-10`..`2019-20`): `SOB_work` (`Q6 | Q8`, Kleene 3-valued).
   - `Nigeria` (W5 `2024Q1`): `farm_work` (`s4aq10 | s4aq11`) and `SOB_work`
     (`s4aq6 | s4aq8`), both Kleene 3-valued via `_either01` (though overwritten
     to `False` where `working_age == 0`).
   - `Malawi` (5 waves `2010-11`..`2024-25`): `wage_work` (`hh_e11 | hh_e10`,
     Kleene 3-valued across all 5 waves), AND modern-wave (`2016-17`, `2019-20`,
     `2024-25`) `farm_work` (`hh_e07a | hh_e07b | hh_e07c`) and `SOB_work`
     (`hh_e08 | hh_e09`) through `_dummy_from_hours(_sum_cols(...))`, where
     `(0, NA)` gives `False`. That follows Malawi's documented partial-sum rule.
     Whether the flags should instead be `<NA>` needs a ruling; this ledger does
     not call it a defect.
3. **`working_age` in `people_last7days`**: **11 of 14** countries compute
   `working_age` from an age-threshold comparison (`>= 6` in Benin,
   Burkina_Faso, CotedIvoire, Guinea-Bissau, Mali, Niger, Senegal, Togo;
   `>= 5` in GhanaAHIES and Malawi 2016-17+; `>= 5` then `>= 10` in Uganda).
   Only **3** (`Ethiopia`, `Tanzania`, `Nigeria`) plus `Malawi` legacy
   (`2010-11`, `2013-14`) read an observed module skip/age-check column.
   - **NA-to-False coercions**: `Niger/2011-12` (`age >= 6` on float64),
     `Niger/2014-15` (`.mask(blank_age, False)`), `Ethiopia` W4–W5 (`s4q00 == 1`),
     `Tanzania` (`hh_e01_1 == 1`), and `Nigeria` (`s3q1/s3aq1/s4aq1 == 1`) turn
     missing codes into `False` instead of `pd.NA`.
   - **Non-working-age overwrites**: `Tanzania` and `Nigeria` overwrite all
     three activity flags to `False` for `~working_age` rows.
4. **Held-data sizing (`Uganda` 8 waves & `Togo` 2 waves)**:
   - Uganda `SOB_work` (7 disjunctive waves, `86,169` built rows):
     `TF=8,776`, `FT=1,477` (`13.95%` of all `10,587` `SOB_work=True` rows),
     `TT=334`, `FF=72,458`, `T_NA=0`, `NA_T=0`, **`F_NA=5`** (`2009-10`: 3,
     `2011-12`: 1, `2013-14`: 1 — exact rows where Kleene OR preserves `<NA>`
     and lossy `fillna(False)` OR would emit a false `False`), `NA_F=0`,
     `NA_NA=3,119`.
   - Uganda `working_age`: `26` under-cutoff rows carry real employment answers
     (`2005-06`: 2, `2010-11`: 12, `2011-12`: 6, `2013-14`: 6); `220`
     at/above-cutoff rows are all-blank; `97` unknown-age rows answered; `14`
     unknown-age all-blank rows dropped by `_finalize_result`; `2018-19` omits
     `3,252` roster members aged 10+ (GH #2278).
   - Togo (`2018`: `25,282` rows; `2021-22`: `28,815` rows; `54,097` total):
     all three activity flags are 1:1 (`0` disjunctions). Under served
     `working_age = (roster_age >= 6)`, **`1,907` respondents (`965` in 2018 +
     `942` in 2021-22) carry `working_age = False` despite answering Section
     4A**, overwhelmingly 5-year-olds (`1,778` aged `[5, 6)`, of whom `15`
     answered `Yes` to 7-day work!) because EHCVM Section 4A's questionnaire
     floor is 5 while the served flag applies the WB/ECVMA cutoff of 6.
5. **Cross-table `labor` parity**: `Malawi::labor::wage-job` registers the
   4-way disjunction `employee = screen==1 | employer.notna() | pay>0 |
   other>0`, whereas `Ethiopia/_/ethiopia_employee_pay.py` applies the exact
   same 4-way disjunction unregistered.

## §5 Proposal, for a ruling (Option 1 vs Option 2)

The cost figures behind this are projections. They assume the registered function
would live in the country module, which every table of that country hashes; nothing
was registered and no hash was compared. The key would sit on 83,045 of Uganda's
99,578 served rows (83.4%), counting rows where the disjunction has a value.

Rulings and notes already in force, which this proposal does not reopen:
Uganda `CONTENTS.org` ("True if either question is Yes, False only if both are
No"), Nigeria's Kleene OR (GH #2188), and Niger's `working_age` cutoff (GH #1927,
which "must never be called Section 4A eligibility").

Proposed: **Option 2** (explicit doctrinal exemption in `derivations.py` /
`data_info.yml` for strict 3-valued Kleene boolean combinations of symmetric
sub-questions measuring one canonical concept and for documented deterministic
age-threshold eligibility indicators), paired with:
1. Enforcing strict 3-valued Kleene OR (`False | NA -> NA`) across the corpus
   (Malawi's modern `farm_work`/`SOB_work` would change; that reverses a
   documented choice).
2. Documenting every country's `working_age` cutoff vs questionnaire floor
   (including EHCVM's `>= 6` vs floor `5`, and fixing NA-to-False coercions).
3. Reserving `Derivation` registration for **heterogeneous-evidence inferences
   and numeric constructions** (`Malawi::labor::wage-job`, its unregistered
   `Ethiopia` twin, `Malawi::people_last7days::partial-sum-hours`, gate-zeros,
   unit conversions) so `Derivation` remains sparse and high-signal.

## §6 Reach

- No runtime, framework or country file changes. No library module imports
  `lsms_library/_disjunction_derivation_audit.py`, and no `_BUILD_TRANSFORMS`
  closure names it. No before/after hash comparison was made.
