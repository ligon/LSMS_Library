# Prior-Art Ledger — sweep-agw-docs-20261221 (AgWelfare documentation lane)

> Lane: `sweep/agw-docs-20261221`, worktree `/local/job43405246/wt2/agw-docs`,
> base GitHub `development` `5b50bfdea` (the #2200 merge). Owner: Sue (AgW docs owner).
> Brief: `/global/scratch/users/ligon/tmp/sue-compute/tasks/lane-agw-docs-20261221.md`
> (governs) over `lane-country-common-20261220.md`. Triage outlines:
> `/global/scratch/users/ligon/tmp/sue-compute/out/agw-triage/TRIAGE.org` §2.

**Search tier used:** ripgrep + git floor. The GitNexus MCP server did not connect
(connection closed), so `rg`/`grep` sweeps stand in for impact and context queries
(CLAUDE.md, "Code intelligence: GitNexus is OPTIONAL").

## §1 Task, restated

Fifteen open issues raised from the AgWelfare work ask the library to record a
source idiosyncrasy in the country notes (`lsms_library/countries/{C}/_/CONTENTS.org`)
before a consumer builds on the affected raw fields. In every case the fields are
either not served by any table, or served unchanged; the deliverable is a dated
CONTENTS entry per issue that states (a) the idiosyncrasy, (b) what the library
serves, and (c) what a user should do, with figures either re-measured here by one
raw read through `get_dataframe` / `get_data_file` in a private data root, or
attributed to the reporter ("reported in #N, not re-measured"). Edits are confined
to CONTENTS.org (plus optional raw-source tests); no build input changes, so the
expected cache cost is 0 hashes, shown by a base/head hash probe with a positive
control.

Items (lane brief): EHCVM-DOCS #2137, #2186, #2189 (Burkina part), #2191;
MALAWI #2185, #2006 (Malawi + Burkina CONTENTS part); NIGERIA #2167, #2177, #2178,
#2176; UG-DOCS #2143 (doc part), #2166, #2231 (doc part; CONTENTS sentence check),
#2189 (Uganda livestock part); TZ-DOCS #2201; ETHIOPIA rider #2134.

## §2 Existing machinery (this task's area)

| symbol | path:line | what it does | tested? | reuse / extend / new |
|--------|-----------|--------------|---------|----------------------|
| `get_dataframe` | `lsms_library/local_tools.py:2401` | sanctioned reader; `missing_codes=` decode (GH #1983) | yes | reuse for every count |
| `get_data_file` | `lsms_library/data_access.py:3349` | fetch a non-tabular file (PDF) to `data_root()` | yes | reuse for questionnaire checks |
| `format_id` | `lsms_library/local_tools.py` | household key formatter | yes | reuse where an issue compares keys |
| `hashprobe.py` / `hashcmp.py` | `/global/scratch/users/ligon/tmp/sue-compute/scripts-ugr/` | corpus hash census | lane-tested | reuse (base / head / positive control) |
| `_crop_cf_table` | `Ethiopia/_/ethiopia.py` (`def _crop_cf_table`) | WB crop factor file decoded to labels | yes | read-only reference for #2134 |
| `_format_agsec_hhid` | `Uganda/_/uganda.py` (`def _format_agsec_hhid`) | AGSEC key = `format_id` except 2013-14 | yes | reference for #2189 Uganda |

## §3 Definitions & conventions in force

- CONTENTS.org is documentation and is excluded from every cache hash (CLAUDE.md,
  "Automatic content-hash staleness": "the build-time `*.org` inputs in `_/` ...
  `CONTENTS.org` excluded as docs").
- "A missing record is not a No": Niger CONTENTS, "2026-11-09 -- Released 16A gate and
  cover records (GH #1530)": "A cover-only record is NOT therefore =Non=".
- Closing-verdict evidence rule (CLAUDE.md, "Adjudicating `absent` cells"): never
  write an unevidenced "not asked"; C4 needs the questionnaire.
- U1 ruling (keys outside `sample()`): keep serving, warned and counted
  (DECISIONS.org:335 per TRIAGE.org §2 #2189).

## §4 Invariants & assumptions

- No household identifiers in CONTENTS or in the ledger (issue #2189 asks for this).
- Data reads only on the compute node (job 43636818), private `LSMS_DATA_DIR`, never the `dvc` CLI.
- One commit per issue, message ending "(issue N)", no closing keywords.
- Entries are dated 2026-12-21 and placed next to the existing notes on the same topic, not
  at the end of the file (the files' tails are where other open branches append; see the
  merge-tree section). Malawi CONTENTS is newest-first, so its entries go at the top. Each
  entry's anchor is listed under Measurements.

## §5 Reuse decision

| quantity | decision (reuse / extend / new) | reason |
|----------|--------------------------------|--------|
| every count | reuse `get_dataframe(..., convert_categoricals=False)` | the brief's sanctioned reader |
| value labels | `pyreadstat` metadata on the `get_data_file` path | labels only; no data bypass |

## §6 Open questions for the human

1. **Malawi 2016-17 panel Module F (#2006).** 1,222 of 1,668 positive `ag_f19` follow
   `ag_f04` = No (73%), against 262 of 6,962 positive `ag_f10` in the cross-section (3.8%).
   The IHPS 2016 panel questionnaire is not held, so whether the panel's F04 was worded or
   routed differently is open. Extending the labour-gate rule (c) to purchase gates would
   be a new ruling (TRIAGE.org, #2006 related note).
2. **Burkina 2014 `W9MONTANT` XOF 32,212,002 (#2006).** It is one row after `W8` = Non, for
   a quantity of 3. It looks like a keying error, not a code. No screen serves it today.
3. **Nigeria W4/W5 (#2177).** This lane counts 619 W4-Yes / W5-`ag1a`-No households on
   4,761. The issue counts 606 on its own 4,688-household subset. Both are stated; neither
   is chosen.
4. **Uganda 2018-19 `s1bq02` (#2231).** The time zone of the timestamp is not known. Which
   contact the 421 + 101 households about half a year apart record is not established.
5. **Niger 2021-22 stock units 100 and 128 (#2137).** The producer's CAPI choice list for
   16D.13b is the missing evidence.
6. **Niger 2014-15 (#2191).** Why 1,475 P1 households have no passage-2 cover is not
   established.
7. **Uganda 2019-20 aggregate (#2166).** The 24 aggregate-only and 23 cover-only keys are
   not explained: is it a sample definition or a crosswalk?
8. **Nigeria W3 C8 card (#2176).** The deployed CAPI choice list would settle which card
   applies.

---

## Measurements

Every count was read on the compute node (job 43636818) through `get_dataframe`, with
`get_data_file` + `pyreadstat` used for metadata only (labels, value labels). Clone at
`5b50bfdea`, private `LSMS_DATA_DIR` under `/local/job43636818/data/`. Scripts are in
`/global/scratch/users/ligon/tmp/sue-compute/scripts-agwd/` and logs in `logs/`
(`agwd-ra` … `agwd-ri`). "Reproduced" means an exact match under the reporter's own
definition. Anything else is stated as "reported in #N, not re-measured", with this
lane's own count and its definition beside it.

| issue | entry (CONTENTS heading) | anchor (placed before) | measured here | reproduced / reported |
|---|---|---|---|---|
| #2137 | Niger "2021-22 stock units 100 and 128 are on no card" | "2026-11-09 -- Recorded onion planting months…" | `s16d_me_ner2021`: 12,232 rows; dropping exact duplicates leaves 8,903; 4,407 have a positive `s16dq13a`; code 128 on 10, code 100 on 1; the printed vague 1 and vague 2 cards (PDF p.84) list 1-7 only | reproduced (10 + 1) |
| #2191 | Niger "2014-15 passage-2 cover holds 2,142 households, food holds 3,143" | "2018-19 EHCVM fishing module has no observations (GH #1983…)" | covers 3,617 / 2,142; positive P2 food 3,143; both 2,076; food only 1,067; cover only 66; a label sweep of 74 files finds no second household date source | reproduced (2014-15); the 2011-12 figure is reported, not re-measured |
| #2186 | Burkina, Mali, Niger "The =s16a= cultivation screen…" | Burkina: "2026-11-09 -- GH #1437…"; Mali: "Prices: what each price table…"; Niger: "2026-11-10 -- Own departure form…" | six-cell table (cover, with 16A, explicit No, none by `vague`); `s19q00` crosstab; `s00q24a` is non-blank and parseable on every cover household with or without a 16A row (one `##N/A##`, Burkina 2018-19; a few outside the fieldwork window) | reproduced (the counts equal the issue's) |
| #2189 | Burkina "Shock and hardship records with no cover household"; Uganda "2010-11 livestock rosters for four households with no cover" | Burkina: "2026-12-11 -- =working_age=…"; Uganda: "2026-10-31 -- Shocks fixed-STORAGE…" | Burkina 2018-19: `s14` 7,017 households against cover 7,010; 7 keys, 13 rows, all `s14q02` = 1. Uganda 2010-11: 4 keys in `AGSEC6B` / `6C` (40 / 47 rows), absent from `GSEC1`, `AGSEC1`, `GSEC2`, `AGSEC2A` and the neighbouring covers | the 7 keys / 13 lines are matched against the raw cover. Burkina 2014 and Uganda's 7 served lines are reported, not re-measured |
| #2185 | Malawi "2024-25 IHS6 Module X: =case_id= is blank on every "No"" | top of file (newest-first) | `hh_mod_x` 12,888 rows; blank `case_id` 3,296, all `hh_x03` = 2; the bridge through `hh_mod_a_filt` is full and one-to-one, and agrees on all 9,592 rows | reproduced |
| #2006 | Malawi "2016-17 Module F: purchase amounts after a printed "No" skip"; Burkina "2014 input purchase amounts after a "Non"" | Malawi: second from top; Burkina: "2026-10-22 -- seed crop names match…" | Malawi Panel: `ag_f04` Yes 787, No 1,752; 1,222 of 1,668 positive `ag_f19` follow a No (MWK 31,108,555); cross-section 262 of 6,962. Burkina 2014: `W8` Non with a positive `W9MONTANT` on 5 rows, XOF 33,317,752 | reproduced (Malawi panel, Burkina 5 / XOF 33,317,752) |
| #2167 | Nigeria "W1 and W2 cultivation screens: two questions, kept apart" | "plot_features (GH #167)" | W1: cover 5,000, `sect11a` 3,299; 31 answer No / Yes and 13 Yes / No; W2: `s11aq1` = 0 on 2 rows | reproduced |
| #2177 | Nigeria "W4 cultivation screen against W5's five-season recall" | "plot_features (GH #167)" | 4,761 households in both rounds; the 2 x 2 table matches the issue's; 619 households answer W4 Yes and W5 `ag1a` No | table reproduced; 606 / 873 / 303 reported, not re-measured (different household set) |
| #2178 | Nigeria "W4/W5 community prices: the price-collection day is not released" | "crop_production: two reported price fields the build does not carry" | 0d is printed on all four W4/W5 forms; a sweep of 205 W4/W5 files finds no price date; the W1-W3 C2/C8 item-price files have no date column | measured |
| #2176 | Nigeria "W3 C8 container codes: community card and household card disagree" | same anchor | the two printed cards' code tables (PDF p.30 / p.53); `c8q2` value labels follow the community card (codes 10-42 checked) | the item-22 unit-value comparison is reported, not re-measured |
| #2201 | Tanzania "Round 1 short-rains sales (5B)…" | "2026-11-08 -- GH #1497: household continuation…" | cruder count: 238 short-rains sales, buyer kg = 100 x sold kg on 42 (0 of 1,529 in the long rains); 81 above 10 x the harvest | the issue's 219 / 78 / 74 / 36 are reported, not re-measured (different eligibility) |
| #2143 | Uganda "2018-19 plot labour: what the release holds, and the 3B season labels" | "Country plot-feature compiler refuses declared-wave read failures (GH #1287…)" | `AGSEC3A` 6,073 x 37, `s3aq34` answered on 6,051, hired days answered on 1,751; `AGSEC3B` 6,134 x 33, of the block only `s3bq35b` (1,728 answered, 955 positive) | reproduced |
| #2166 | Uganda "The producer's consumption aggregates: keys and coverage" | "nonfood_expenditures (GSEC14B / GSEC15C)…" | 2013-14: 3,118 rows, 1 exact repeat, 0 conflicts, 2 cover-only; 2019-20: 3,075 both, 24 aggregate-only, 23 cover-only; `hsize` NA on 25; `nrrexp30` NA on 25 and non-positive on 12 more | reproduced |
| #2231 | Uganda qualifier under "2026-11-25 -- Gregorian cover-date parsing (GH #1045)" plus "What each household cover's date is the date of" | "Uganda plot_features: qualified fixed-STORAGE compiler/consumer checkpoint" | per-wave cover date labels; 2015-16 `h1bq6a` x `h1bq7a` (1,542 / 1,152 / 389 / 117); `VISITOUTCME` 15 on 2,775, 17 on 465; 2018-19 `s1bq02` minus the served date: 0 days 2,514, -1 day 65 (22 at 23:00), +150..210 days 421, -210..-150 days 101, other 75 | measured (the issue gives no counts to reproduce) |
| #2134 | Ethiopia "*** 2021-22: unit codes whose labels differ…" | "*** 2015–16 ESS3 food and crop reference factors (GH #833)" | 62 codes; 56 labels are written differently; after `_clean_unit_label`, 7 still differ (codes 5, 6, 41, 42, 43, 113, 172) | measured; the issue's 57 / 262 / 36 / 21 / 12 / 2 are reported, not re-measured |

Corrections made after review, each in its own commit:
- #2231: 75, not 73. 22 of the 65 are at 23:00, and 41 of the other 43 fall between 00:00
  and 11:00. `AGSEC1` agrees on all 2,619 households where both record a date. `s1bq07b`
  is now named. The 2009-10 `visit` label was confirmed: "Visit in Which HH was
  Administered in HH Qx in Full".
- #2006: F37 is the free-input question. The panel F04 reading is an inference.
- #2134: the seven-label count is now measured.
- #2178: W1-W3 checked as well.
- #2186: `s00q24a` is non-blank and parseable, not "valid"; some dates fall outside the
  fieldwork window. The section references for the `visite2` gates are fixed. The three
  files that needed Latin-1 labels are read, and none matches. `superf` is named as a
  construction.
- #2191: no second date source. This was confirmed on the untruncated `agwd-rf` log: only
  the two covers' `MS00Q03A/03B/04A/04B/07/09` are collection dates. The other hits are
  birth dates, an enterprise start date and hour counts.

## Hash probe

`hashprobe.py` (`scripts-ugr/`) was run on the node in fresh clones, each with a private data
root. Base was `5b50bfdea` (step `agwd-hp-base`) and head was `8e0ea9199` (step `agwd-hp-head`).
The positive control was step `agwd-hp-ctl`: head with one newline appended to the uncommitted
`Niger/_/categorical_mapping.org`.

| comparison | `_table_cache_hash` | `Wave._input_hash` | `build_transforms_fingerprint` | `framework_imports_fingerprint` |
|---|---|---|---|---|
| base vs head | 0 / 559 | 0 / 2,345 (30 `None` on both sides) | 0 / 45 | 0 / 38 |
| base vs control | 25 / 559, all Niger | 100 / 2,345, all Niger | 0 / 45 | 0 / 38 |
| head vs control | 25 / 559, all Niger | 100 / 2,345, all Niger | 0 / 45 | 0 / 38 |

The probe was re-run at `bb7613dd5`, the last CONTENTS commit (step `agwd-hp-final`).
Against base it moves 0 / 559, 0 / 2,345, 0 / 45 and 0 / 38. Against the control it moves
Niger's 25 and 100 hashes only. Later commits touch only this ledger, which is outside the
countries tree.

## Tests and mutants

None committed. The brief makes raw-source tests optional, and none was run on the node at
head with a mutant, so none ships. As a result, #2137's request for a regression check and
#2191's request for a test separating a missing cover from a missing food report are not
done. Both issues are therefore "Addresses", not "Resolves".

## Merge-tree

This was run read-only in a throwaway clone (`scratchpad/mt`), using
`git merge-tree --write-tree`. The final run used the branch at `bb7613dd5`, the last
CONTENTS commit; later commits touch only this ledger. The run was repeated three times, at
`8e0ea9199`, `14afce0fd` and `bb7613dd5`, because sibling lanes were still committing.
`git ls-remote` confirms GitHub `development` is still `8034b77db`. The other side was each of: fresh GitHub `development` (`8034b77db`, #2229) and
every `sweep/*` branch on the mirror whose changes since its merge base touch one of the
eight CONTENTS files.

| branch | touches | result |
|---|---|---|
| development `8034b77db` | Ethiopia, Mali | clean |
| agw-consumption, agw-nigeria-niger, agw-uganda (all 20261221) | Ethiopia, Mali (+ Niger, Nigeria, Uganda) | clean |
| ethiopia-followup-20261221, framework-small-20261221 (new in the last run) | Ethiopia, Mali / Malawi, Mali, Nigeria | clean |
| agw-ehcvm-malawi-20261221 | Burkina, Niger | clean |
| cache-20261220 | Malawi, Niger, Uganda | clean |
| crop-disposition, crop-kg (20261221) | Burkina, Ethiopia / Malawi, Mali | clean |
| ehcvm-b-20261220 | Burkina | clean |
| framework-20261220, framework-g123-20261220, framework-g13-fix-20261221 | seven of the eight | clean |
| mali-sex-2168-20261221 | Mali | clean |
| missing-code-decisions-20261221 | all eight | clean |
| plot-labor-keys-20261221 | Burkina, Ethiopia, Mali, Niger | clean |
| tanzania-nps-plots-20261221 | Tanzania | clean |
| uganda-u15-20261220 | Uganda | clean |
| ehcvm-a-followup, ethiopia-kg (merged) | Mali / Ethiopia | clean |
| **followups-20261219**, **review-followups-20261219** | Ethiopia, Nigeria, Uganda | **conflict, pre-existing, not this branch's** |

The two `followups` branches conflict in `AGENTS.md`, `docs/api/metrology.md`,
`docs/guide/metrology.md`, `tests/test_metrology_reader.py` and `Uganda/_/CONTENTS.org`.
The Uganda conflict is the same single five-line block whether merged against this branch,
against base `5b50bfdea` or against `development`, and none of this branch's lines is inside
it. It predates this lane and is not this lane's to remove. `git diff --check
5b50bfdea...HEAD` is clean.

## Draft PR body (unposted)

Title: `AgWelfare docs lane: CONTENTS entries for fifteen source idiosyncrasies (2026-12-21)`

```
Documentation only. This PR adds dated entries to eight country CONTENTS.org files
(Burkina Faso, Ethiopia, Malawi, Mali, Niger, Nigeria, Tanzania, Uganda), one commit per
issue, plus correction commits after review. No served value changes. A cache-hash probe
on base and head moves 0 of 559 table, 0 of 2,345 wave, 0 of 45 build-transform and 0 of
38 framework-import hashes. Its positive control, one byte in
Niger/_/categorical_mapping.org, moves Niger's 25 and 100 hashes and nothing else.

Resolves #2186
Resolves #2185
Resolves #2177
Resolves #2178
Resolves #2189
Addresses #2137, #2191, #2006, #2167, #2176, #2201, #2143, #2231, #2166, #2134

Each entry states the idiosyncrasy, what the library serves, and what a user should do.
Figures were re-read from the raw files through get_dataframe in a private data root.
Where this PR's definition differs from the reporter's, the entry says "reported in #N,
not re-measured" and gives its own count beside it.

- #2137 Niger 2021-22: stock units 100 and 128 are on no printed card (10 + 1 records).
  Their meaning is not established.
- #2191 Niger 2014-15: the passage-2 cover holds 2,142 households, while 3,143 have P2
  food. 1,067 have food with no cover. No second household date source is released.
- #2186 Burkina, Mali, Niger: who has an s16a cultivation answer, in six cells.
  s19q00 is an enumerator check, not a substitute. The released visit dates do not
  separate the missing rows.
- #2189 Burkina 2018-19 shocks (7 keys, 13 rows) and Uganda 2010-11 livestock (4 keys)
  have no cover household. They are served, and no mapping drops a match.
- #2185 Malawi 2024-25 IHS6 Module X: case_id is blank on all 3,296 "No" rows. The cover
  bridge recovers every one.
- #2006 Malawi 2016-17 panel Module F (1,222 of 1,668 amounts after F04 = No) and
  Burkina 2014 (5 rows, XOF 33.3m): no reader exists. The entries give the rule for one.
- #2167 / #2177 Nigeria: the W1/W2 cover and agriculture screens, and W4 against W5's
  recall. These are separate questions to keep apart.
- #2178 Nigeria: question 0d (the price-collection date) is printed on all four W4/W5
  community forms and released in no file. No wave's item-price file carries a date.
- #2176 Nigeria W3: the community and household cards number containers 11-112
  differently.
- #2201 Tanzania R1 5B: short-rains sale kilograms look 100 times too large. The entry
  gives a report-only rule.
- #2143 Uganda 2018-19: the release holds visit A hired labour only. The 3B season labels
  are noted.
- #2166 Uganda: keys and coverage of the producer's 2013-14 and 2019-20 consumption
  aggregates.
- #2231 Uganda: what each household cover's date is the date of. The GH #1045 sentence is
  qualified, not rewritten.
- #2134 Ethiopia 2021-22: seven unit codes whose section 9 and crop_cf_wave5 labels do not
  fold.

Residual work is carried elsewhere:
- GH #2211, household participation answers: #2185 (the triage names its HHID bridge as a
  prerequisite), #2186, #2167 and #2177. #2167's suggested regression check on the coding
  and the overlap is not named in #2211 or the triage, so #2167 stays open.
- GH #2212, producer consumption aggregates: #2166.
- Uganda P10, visit-level interview dates: #2231.
- Uganda P13, 2018-19 acquisition: #2143.
- The #2097 acceptance checklist: #2201.

Ledger: .coder/ledger/sweep-agw-docs-20261221.md

🤖 Generated with [Claude Code](https://claude.com/claude-code)
```

## Draft close comments (unposted)

Each comment is for an issue the PR says it resolves. Post one only after the PR merges.
"Resolves" is used only where every ask is done, or is carried by a packet that names it.
#2167 was downgraded to "Addresses" on that rule, because its regression check is not
named in #2211 or the triage's P1.

**#2186.** Documented in the Burkina Faso, Mali and Niger CONTENTS ("The =s16a=
cultivation screen…", 2026-12-21). The entries cover:
- which of the six EHCVM cells release a 16A row for the No answers: Burkina 2021-22 and
  Mali 2021-22 do; the other four release rows only for households that answered;
- that a household with no 16A row has no answer;
- what Section 19's `s19q00` adds, and that it is an enumerator check that must not fill a
  16A answer;
- that the released visit dates do not separate the missing rows.

The counts equal yours. The cross-country participation feature, which keeps unobserved,
No, Yes and conflicting reports distinct, is GH #2211.

**#2185.** Documented in Malawi CONTENTS ("2024-25 IHS6 Module X…", 2026-12-21).
- Reproduced: `case_id` is blank on all 3,296 rows that answer No.
- The cover `hh_mod_a_filt` gives a one-to-one HHID-to-case_id bridge. It has full support,
  agrees on all 9,592 rows where both ids exist, and recovers every blank row.
- The entry gives the rule: map through the cover before `cs_i` and keep both answers.

The triage of the participation packet (GH #2211) names this bridge as a prerequisite for
Malawi. The four checks you list were run once for this note: unique, full support,
agreement where both ids exist, and both answers survive. They should become tests when the
bridge is built. The IHPS 2024 panel's Module X was not checked for blank keys.

**#2177.** Documented in Nigeria CONTENTS ("W4 cultivation screen against W5's
five-season recall", 2026-12-21).
- Your 2 x 2 table is reproduced on the 4,761 households in both rounds.
- On that set, 619 households answer Yes in W4 and No in W5's `ag1a`. Your 606 / 873 / 303,
  on 4,688 households, are cited and not re-measured.
- The rule: never let the recall fill or overwrite the contemporaneous answer.

The aggregate test you suggest applies if these fields become a feature. That feature is
GH #2211, which asks for its own join test.

**#2178.** Documented in Nigeria CONTENTS ("W4/W5 community prices: the price-collection
day is not released", 2026-12-21).
- Question 0d is printed on all four W4/W5 community forms.
- A sweep of the names and labels of all 205 W4/W5 files found it nowhere. The only
  community dates are the covers' `InterviewDate`.
- The W1-W3 item-price files that `community_prices` reads carry no date either.
- The entry says to keep the price date missing and not to substitute the interview date.

**#2189.** Documented in Burkina Faso CONTENTS ("Shock and hardship records with no cover
household") and Uganda CONTENTS ("2010-11 livestock rosters for four households with no
cover"), both 2026-12-21.
- Burkina 2018-19: the 7 keys and 13 rows have no cover, roster, food or plot record.
- Uganda 2010-11: the 4 `AGSEC6B` / `6C` keys are absent from `GSEC1`, `AGSEC1`, `GSEC2`,
  `AGSEC2A` and the neighbouring covers.
- In both countries the keys use the same formatter on both sides, so no mapping drops a
  valid match.
- The library keeps serving these records. The notes give the expected counts.
- Burkina 2014's single household was already recorded under GH #1464.

---
### Phase 3 — verification

- Probed at `8e0ea9199` and again at `bb7613dd5`, the last CONTENTS commit: 0 hashes
  moved. The positive control moved Niger only.
- `git diff --check 5b50bfdea...HEAD`: clean. `find lsms_library/countries -name '*.parquet'`:
  empty.
- Merge-tree: clean against development and every sweep branch, except the pre-existing
  `followups` conflict above.
- No push other than the post-commit publish hook, and no GitHub writes.
