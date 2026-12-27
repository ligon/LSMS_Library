# Prior-Art Ledger — #2211 EHCVM and Mali EAC-I participation

**Search tier used** — git and ripgrep at 5d46293a5. GitNexus unavailable.
Inherits [STANDING.md](STANDING.md). The initial review and rulings are in
[the first ledger](sweep-agw-participation-20261221.md), especially lines
109–112, 183 and 957–962.

## §1 Task, restated

Extend the registered `farm_participation` table to the first EHCVM round
in all eight countries, the six later rounds still missing and Mali's
two EAC-I surveys. Register the table in the six new countries. Keep both
2021–22 producers already served. Retain one row per question and household,
including unobserved questions. No summary indicator.

## §2 Existing machinery

| Symbol | Path and line | Use | Existing test |
|---|---|---|---|
| Screen, Source, route, Question | lsms_library/farm_participation.py 119–206 | file, skip, season and visit declarations | tests/test_farm_participation.py TestResponses |
| read_screen, assert_copies_equal | same 219–275 | source labels, IDs and duplicate answers | same test module |
| build, check_spine | same 333–475 | roster collapse, answer classes, reviewed households | TestResponses, test_delivered |
| _fp_file and farm_participation | countries/Mali/2021-22/_/data_info.yml 450 and mapping.py 451 | YAML file-list origin and wave hook | TestMaliYamlRoute |
| build_wave | countries/Burkina_Faso/2021-22/_/farm_participation.py 42 | wave script with literal source paths | test_delivered |
| attach_attrs, merge_attrs | lsms_library/country.py 6590, feature.py 283 | read-time counts and disagreements | test_delivered, test_feature_attrs_carriers.py |

Country paths here are under lsms_library. A caller search also covered
local_tools, transformations, the country modules and tests. Senegal's
whole-scheme digest lives in tests/test_gh1500_senegal_missing_food_unit.py
357. Its protected food hooks and both wave configurations stay unchanged.

## §3 Definitions and conventions in force

Use STANDING.md §3, CLAUDE.md, lsms_library/data_info.yml 124 and 1474,
SkunkWorks/farm_participation.org §§1–4 and the 2026-12-21 and 22 rulings
there. The 2026-12-27 decisions include released 18.01 in the four later
surveys holding answers. Q7 still applies to Burkina Faso and Mali.
Leave disputed campaign labels blank. Season names a question's reference
period only where the sources agree.

## §4 Invariants and assumptions

- STANDING.md §4. Build the wave's own raw `i`, then use the framework's
  single panel walk and sample cluster join. No copied weights or `v`.
- The eight country CONTENTS.org files and #1483 distinguish fieldwork
  groups from visit routing. The cover lacks a released second-contact flag.
  A timestamp or a missing roster cannot supply a negative or prove a skip.
  Review the group-dependent wording against Burkina #1482, Niger #1555,
  and the held wave forms. Both may disagree with the pooled label.
- Use ruling 2 on the full interviewed cover and outside households. Retain
  Senegal's 11 blank-status interviews, exclude 728 explicit Côte d'Ivoire
  noninterviews, and retain Mali's 13 conflicting 2014–15 second interviews
  and eight 2017–18 outside households. No invented cluster for the eight.
- Mali's P2 fishing question on MEN_LOURD p.25 uses three months. Keep both
  livestock questions and the two disagreements. Check the 2017–18 copies
  against the originals. The five blank fishing modules are unobserved.

## §5 Reuse decision

| Quantity | Decision | Reason |
|---|---|---|
| Response, Code, Routing, Season, counts | reuse the shared builder and attrs | implements the vocabulary, skip and overlap rules |
| EHCVM input and questions | new shared adapter with existing YAML and script routes | release-specific cover eligibility, campaign conflicts and exact livestock option dictionaries |
| EAC-I | extend Mali's YAML hooks | separate passage periods, cover routing and supplemental parcel copies |
| Household and panel IDs | reuse country and wave formatters and the framework walk | a second substitution changes some Niger and Senegal households |
| Registration and tests | extend the country schemes, reviewed spines and existing assertions | verify every question and retain earlier checks |

## §6 Open questions for the human

None for this scope. The 2026-12-27 decisions above resolve the earlier
ambiguities. Exclude the separate five-year forestry planting question.

### Phase 3 — verification

- **OK (§§2–5)**. `_participation_files.split_files`, `passage_screens` and
  `livestock_labels` verify file membership, matching passages and exact
  dictionaries before calling the existing screen and response machinery.
  The global label classifier and the original Code are unchanged.
- **OK (§§2–5)**. `ehcvm_participation._Release`, the file markers,
  `_fields`, `_paths`, `from_yaml`, `from_files` and `_build` serve the
  reviewed questions through 11 YAML hooks and three wave scripts. The
  18,891 disputed crop answers retain a blank Season. Independent groupings
  of the raw responses and the sample join agree on all 257,905 new rows.
- **OK (§§2–5)**. The two EAC-I hooks, their markers and
  `_check_fp_copies` use the shared copy check, routing and question
  declarations. The independent comparison covers all 51,822 rows,
  including both livestock disagreements, 48 fishing codes of 9 and the
  24 rows missing a cluster. The two household files repeat their own
  cover result exactly. Results differ across passages on 57 keys.
- **OK (§§2–4)**. Reviewed spines, registrations, test assertions and
  CONTENTS agree with the recorded counts. The existing Burkina Faso
  and Mali 2021–22 deliveries compare equal. Removing the one Senegal
  registration reproduces its original scheme digest. Both waves' food
  rows, types, order and attributes compare equal. The new dependency
  tests cover the campaign decisions and the shared livestock labels.
