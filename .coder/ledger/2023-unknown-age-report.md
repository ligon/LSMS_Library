# Prior-Art Ledger — members left out of household_characteristics for want of an age (GH #2023)

**Search tier used:** ripgrep + git (no GitNexus index here).

## §1 Task, restated
Ruling 10: warn and count, per household and through `Feature()`, the members `household_characteristics` leaves out because their age is
unknown. Change no served count.

## §2 What the definition says
`transformations.roster_to_characteristics` applies the residence filter, then `dropna(subset=['sex', 'age'])`. A person dropped there is in no
bucket and not in `log HSize`. A guard "counts and names" and never edits (CLAUDE.md, Sites Q, I, C).

## §3 Existing machinery
| symbol | where | use |
|---|---|---|
| `roster_to_characteristics` | `transformations.py` | gains `on_members=`, a callback on the rows the residence filter keeps, so that the filter is not copied |
| `null_index_audit`, `sampling` (Site C) | library | the pattern: own warning and error class, ledger, accessor, lever, "a broken audit never breaks a read" |
| `_food_expenditure_coverage` | library | the pattern for `attrs`: the key is absent where there is nothing to report |
| `feature._ATTRS_CARRIERS` | `feature.py` | one entry added, last |
| `_legacy_can_build`, `_GENERIC_BUILD_FAILURES` (GH #1546) | `country.py` | the report runs outside the `try`, and the error subclasses `Exception` |

Not added to `_build_registry._EXCLUDED_CALLABLES`: none of it is in a build closure (0 hashes, below).

## §4 Measurements
Cold, one private root per arm: development `1ab8d3a92` against `82d1dd8de`. The later commit moves no count; it stops writing the record where nobody
is left out.

- `household_characteristics` over all 38 countries: 35 frame-equal, 674,572 rows. Armenia and Nepal fail on both sides (no data); Panama has no roster.
- Left out, people / households / households not served: 23,003 / 11,808 / 355, in 58 waves of 23 countries. 155 have no sex either.
- Largest: Nigeria 15,703 (2016Q1 6,651, 2015Q3 5,268, 2012Q3 2,663, 2013Q1 1,073), Uganda 4,137, Malawi 1,133, South Africa 497, Liberia 471.
- Nigeria 2015Q3: `s1q4` ("Is [NAME] still a member of this household?", post-planting questionnaire, 1 yes, 2 no) is 2 for every one of the 5,268, and `s1q6` (age) is blank for nobody else.
- These counts are before the separate change that serves age 0 to babies born in the year of the visit (`sweep/infant-ages-20261223`).
- Hashes: 0 of 575 country tables, 0 of 2,411 wave tables, 0 of 48 build and 0 of 38 import fingerprints.
- Merge-tree: clean against development `23ac02291`, `sweep/infant-ages-20261223` and `sweep/missing-code-followup-20261222`.
  `sweep/framework-small-20261221` (`356f63fd7`) conflicts in `tests/test_feature_attrs_carriers.py` only: both add a carrier's entry to
  the same lists. Whichever lands second keeps both, and `unknown_age_members` is then entry 17 instead of 16.

After the review of #2330 (2026-12-23):
- Nigeria raw files, blank age by "still a member": 2015Q3 5,268 No, 0 Yes; 2016Q1 6,651 No, 0 Yes; 2012Q3 2,664: 2,168 No, 494 Yes, 2 unanswered.
  2013Q1 1,073: 1,054 No, 5 Yes, 14 unanswered. The 13,701 rows of leavers in 2018-19 and 2023-24 are dropped by the wave scripts. Recorded in
  Nigeria's `CONTENTS.org`.
- From the review, not repeated here: in Malawi 2016-17, 934 people have a blank `hh_b05a`, 847 of them flagged as current members and 5 as left for good;
  all 165 unserved households have a current member; all 934 have a birth month and year. In Liberia the 471 counted are "don't know" (999).
- An age and no sex: 1,302 people in 8 countries, 1,264 in EthiopiaRHS. Counted again on the served rosters: the same, and 5 of their households are
  not served and have nobody without an age (EthiopiaRHS 3, Kazakhstan 1, Nigeria 1).
- A count that could not run used to warn from inside the build and be silent under the lever. It is now carried to
  `report_unknown_ages`, which warns, or raises under `LSMS_AGE_STRICT=1`. Its text gives the error's class only, because a message can quote a household id.
- At `e85e255de`: 0 hashes move (575 / 2,411 / 48 / 38); 866 tests pass; nine new mutants each fail a test.
  Three of the review's four survivors were among them. The fourth, one count dictionary shared between calls, was not: it still passed.

After the second review (2026-12-23):
- `stacklevel` 6 pointed at whatever called the user's code; it is 5. Through `Feature()` the warning now names a line of `feature.py`; it still names
  its country. The new test compares the line number, by attribute and by `getattr`, for both warnings.
- A count that fails once and then succeeds on the same object: tested. It fails with the shared dictionary.
- Only the class name of a failed count's error is kept, so no traceback prints a household id. *Cost:* the traceback no longer says where the count
  failed; to find out, call `unknown_age_audit.count_unknown_ages` on the roster directly.
- Mutants, each failing a test: `stacklevel` 4, 6 and 7, a wrong level on the failed-count warning alone, the shared dictionary, the error kept instead
  of its name, and the error kept beside its name.
- 2,977 tests pass (this file, the age, `household_characteristics`, residence, attrs-carrier and harness files, and every test that reads `AGENTS.md`);
  `gen_data_method_docs.py --check` passes. Hashes against development `1ab8d3a92`: 0 of 575, 0 of 2,411, 0 of 48, 0 of 38.

## §5 Pull request body

Resolves #2023.

**`household_characteristics` now says how many members it leaves out because their age is unknown.** Those people are in no age group and not in `log HSize`, so the groups still add up to the household size and nothing showed that somebody was missing.

No served count changes. In all 35 countries that can be built, 674,572 rows, the table is identical to development's.

**What a user sees**
- An `UnknownAgeWarning` for each country, with the number of people and households by wave.
- `df.attrs['unknown_age_members']`, the same numbers as data. `Feature()` carries it for every country.
- `unknown_age_reports(country=)`, which lists each household and how many of its members were left out, so that the household can be set aside.
- `LSMS_AGE_STRICT=1` makes it an error.
- If the count itself cannot run, the warning says so, with the kind of error only, and `LSMS_AGE_STRICT=1` refuses the table. This happens in no country today.

**What it finds:** 23,003 people in 11,808 households, in 58 rounds of 23 countries. 355 of those households have nobody left to count and are not served at all, 165 of them in Malawi 2016-17 and 104 in Liberia. The case in #2023, Nigeria 2019Q1, is one person in one household. Two separate changes will lower these counts: age 0 for babies born in the year of the interview (about 400 people), and Malawi 2016-17's ages from birth month and year (up to 934 people and 165 of the 355 households).

**Who these people are differs by country, and the report cannot tell.**
- *Nigeria, two thirds of the total: mostly people who have left.* In both 2015-16 rounds, all 11,919 are recorded as no longer members, and the form skips their age. Leaving them out is right.
- *Liberia: residents.* The age was answered "don't know", and the 104 households are missing from the table for want of an age.
- *Malawi 2016-17: residents too.* 847 of the 934 people with a blank age are recorded as current members, and every one of the 165 households has one. A separate change now fills these ages; this line can go when it lands.

**Choices to confirm**
- *A failed count is refused under `LSMS_AGE_STRICT=1`*, since nobody could check that table.
- *People with an age and no recorded sex.* The table leaves them out too, and this report does not count them: 1,302 people in 8 countries, 1,264 of them in EthiopiaRHS. Five of their households are not served and appear in no report. The guide, `AGENTS.md` and the method's help now say so. Counting them would need a second figure beside this one, since their age is known.
- *A lever of its own.* `LSMS_READ_STRICT` was the alternative. It is meant for empty columns and keys, which should not happen. A blank age is usually what the survey recorded, and it occurs in 23 of 35 countries, so sharing the lever would make it unusable.
- *Who is counted:* everyone the residence filter keeps whose age is missing, whether or not their sex is known (155 have neither).
- *Households are listed by the accessor, not in `attrs`*, as Site Q does with its offenders. The warning names no household.
- *No record where nobody is left out for want of an age*, as with the other reports.

**Cost:** no cached table rebuilds (0 of 575 country tables, 0 of 2,411 wave tables).

**Tests:** `tests/test_gh2023_unknown_age_members.py`. They fail if the count is removed or made before the residence filter, if a failed count is silent, passes the strict setting, or marks a later call, if the warning points at any line but the user's, if the warning names a household, if `Feature()` or `market=` loses the report, or if the audit harness treats a failed count as expected.

🤖 Generated with [Claude Code](https://claude.com/claude-code)
