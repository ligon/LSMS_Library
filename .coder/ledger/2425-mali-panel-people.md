# GH #2425: Mali 2021-22, which 2018-19 household a household is

Per-task prior-art ledger. Branch `sweep/mali-panel-people-20261224`, from development 555f16471;
development dc34b5ec0 merged in on 2026-12-24.

## 1 Task and rulings

Maintainer, 2026-12-24, relayed by the coordinator. First: "Mali 740009 and 740010 crosswise, Mali
1145010 -> 1145012." Then the plan of this ledger's first version, whole: "1. The 17 households linked
to the number stated on the cover, and 105012 to 105011. 2. New ids for 684001 and for today's
1084012. 3. The 9 marked "Non" whose people match their own number."  Coordinator, with it: "Put all of
it into the one Mali branch, so that ids change once. Replace the occupied-number guard as described,
with its mutant. The 42 unclear and 16 that fit neither stay as they are, counted in CONTENTS.org; the
households where nobody remains are held for #2430."
Then, after 97 linked households had been read by hand (5b): each of the twelve that are other people "gets
an id of its own", "in separate entries, each with its evidence": eleven with nobody recorded as still a
member, and 45-2. "The 41 unclear ones keep their link and are listed."

## 2 Prior art

- `Mali/_/panel_ids.py` (the only place that decides links), GH #536 (links to a number in use were
  left out), GH #1494 (`EHCVM21_` on every raw 2021-22 id). Reused: `mali.i`, `EHCVM21_PREFIX`,
  `id_walk`, `derivation_inputs`.
- The pattern (named table, registered function and inputs, evidence test) is that of the Senegal,
  Niger and Burkina Faso branches of the same issue.
- GitNexus unavailable here; call sites swept with `rg`: nothing imports `Mali/_/panel_ids.py` but
  `tests/test_gh1494_mali_2021_namespace.py`, which ran parts of it by syntax tree and now calls it.
- Four tests pin the SHA-256 of `updated_ids.json`, so that nobody changes the approved map unreviewed
  (`test_gh1528_mali_sold_namespace.py`, `test_gh824_mali_ehcvm_crop_production.py`,
  `test_mali_crop_survey_kg.py`, `test_mali_namespace_oracle.py`). This change is the reviewed one: the
  pins name the new map, and `test_gh1494_mali_eaci_namespace.py` counts 5,023.

## 3 What was done

- `_/panel_ids.py` can be imported (its decisions are functions; it reads and writes only as a
  script). A flagged household goes to its own number; `LINKED_BY_PEOPLE` (21 linked, 2 not) and
  `OWN_AGAINST_FLAG` (9), `OTHER_PEOPLE` (11) and `OTHER_PEOPLE_STILL_THERE` (45-2) come before that.
- 5,023 links, before 5,011: 17 + 9 new, 684-1, 1084-12 and the twelve gone, four targets changed (740-9,
  740-10, 1145-10, 105-12). 5,002 go to the own number. 1,120 are not linked. The flag has the same totals
  (5,023 "Oui", 1,120 "Non") by chance: 17 linked ones are "Non", and 17 "Oui" are not linked.
- The stated number with its grappe is no longer followed by rule. It never was in effect: the guard
  dropped all 11 that state another. 9 are now linked by name; 244-8 and 705-2 stay unlinked.
- The guard of GH #536 is replaced by "no two households linked to one". No raw 2021-22 id is
  anybody's 2018-19 id, so `id_walk` can tell a walked frame from a raw one whatever it holds, chains
  and swap included.
- Four registry entries, with both rounds' rosters as inputs. `sampling.yml`: 420 of 5,023 linked
  households change stratum (was 415 of 5,011; the five more are in regions that were relabelled).

Evidence for each of the 44: the three tables and the notes in `Mali/_/CONTENTS.org`, recounted by the new test.

*Judgements.* 684-1 may be a branch of 684-3 (4 of its 7 listed people are 684-3's, the head too, but
today's 684-3 has three others with its own head). One id cannot serve both. The weakest links are
705-5, 25-6 and 1084-10; the coordinator read their rosters by hand as well.

## 4 Checks

All on 2026-12-24, twice: first `abf414f8a` against development `555f16471`, then the merge
`7933087b4` (with development `dc34b5ec0`, GH #2440's new table included) against `dc34b5ec0`.

- *Cold, every table* (27, then 28): after renaming the 44 ids in base's 2021-22 rows, every table is
  equal, row for row and value for value, and `Feature()` serves the same number of rows. `planned_crop_sales`
  has the new ids too.
- *Warm, a second time in the process, and with `assume_cache_fresh=True`*: equal to the cold build. *2021-22
  alone, on a second cold root*: equal to the 2021-22 rows of the whole build.
- *Cache hashes* (every country, config only), against `dc34b5ec0`: 29 of 591 country-table and 116 of
  2,506 wave-table hashes move, all Mali's and all of its; 0 of 54 build fingerprints. That
  Mali moves is the positive control. (Against `555f16471`: 28 of 588, 112 of 2,495, 0 of 53.)
- *Tests with data*, before the merge: the 16 changed or related files through the CI shard plugin, 700 passed,
  2 skipped (they want a cached Uganda); the four files that pin the map, 141 passed; every other test that
  names Mali, 1,671 passed, 20 skipped. The step of the last recorded one process killed for memory; no test
  failed. After the merge: the seven changed test files and ten related ones (planned sales, price names,
  derivations, consumption, strata, `id_walk`, panel ids and attrition), 643 passed, 2 skipped.
- *Mutants*, 19, before the merge, all caught: a linked household left on its raw id; a link missing from
  `panel_ids.json`; 740-9 and 740-10 back; 105-12 back; 684-1 linked again; one of the nine not linked; a 24th
  by name; a tenth against the flag; two linked to one allowed; a target that does not exist allowed; a named
  household flagged Oui allowed; the guard of GH #536 back; a stated number with its grappe followed; 27-10
  left on its 2018-19 id; 45-2 linked again; a 13th unlinked by name; 45-2 put with the eleven; an "other
  people" household flagged Non allowed; `panel_ids.json` written without the prefix.
- `check_panel_consistency('Mali')` passes on a current cache (in the tests). On an outdated one it reports
  mixed ids until `household_roster()` has been read once: it does not check the cached file (development too).

## 5 Not done

- Three blank forms of the 2018-19 food file (household number 0 in grappes 1, 2 and 5; served as `1000`, `2000`
  and `5000`) are not on the cover. They are in development too and are left as they are. The new
  test names them.
- 40 households linked to their own number while the cover states another are unclear, and 17 fit
  neither (at most one person each; two of these, 1129-6 and 1129-11, are now unlinked); 28 clearly
  fit their own.  (Recounted 2026-12-24 after the review, with the rule for ties that `CONTENTS.org` now
  states; this ledger said 42, 16 and 27, as the ruling in section 1 does.) The others as before.
- Of the 160 that state another number and had an id of their own, six pass one test weakly: 39-6,
  81-7, 134-7, 515-12, 660-3, 781-3. 469-11 and 1059-1 fit their own number by the people but have no
  list. All unlinked, as before.
- Nobody remains (held for GH #2430). Mali's file has no code for "gone", so the rule of the other
  countries cannot be applied. 142 linked households have nobody recorded as "still a member"; in 110 of
  them people are coded forgotten or new, mostly in whole grappes (321, 423, 776, 1101) whose people do
  match. Of the 142, 10 have no person matched within one year of birth, 5 within two, 5 within three.
- Sex and birth year alone cannot tell a replaced household. Nobody matches within one year of birth
  in 388 of the 5,023 (224 within two, 149 within three). The coordinator compared members by number
  and found most of them (400 then, with the twelve) to be the same families with badly recorded
  ages; recounted here, the same: sex
  agrees for 96% of the members (all others 97%, a random household of the grappe 64%), the relation to
  the head for 88% (90%, 71%), the birth year within two for 12% (73%, 18%). In 340 of the 375 that can
  be compared every sex agrees. The sex is asked again in 2021-22 (questionnaire, question 1.01;
  manual, "Demandez au répondant ... Ne vous fiez pas au nom"; 2.8% differ), so the agreement is evidence.
  Whether the tablet showed the earlier answer is stated nowhere.
  (The first version of this ledger gave 22, 16 and 14 as if for all linked households; they were for the
  154, one more then, with nobody recorded as still a member.)
- No table is stopped by blank forms, as Niger's `subjective_well_being` was: no 2021-22 file of Mali
  has a household number that is not on the cover, and the prefix would keep it apart.
- `panel_weight` unchanged; one ruling for the EHCVM countries together is pending.

## 5b 97 linked households looked at by hand (the 12 marked "another" lost their link)

Asked for by the coordinator, 2026-12-24, for GH #2430: both rosters read side by side (member number, sex,
birth year, relation to the head). "Same" = at least two people found again within two years of birth
whatever their number, and the rest fits; "another" = head and couple do not fit at all, or children born
before 2018 were not there in 2018-19; the rest is unclear. One reading, not a rule.

- *73 where two or more are still members and half or fewer of them agree in sex.* Same family 49, another
  1, unclear 23. Mostly the members are the same and numbered in another order, or the man is gone and his
  wife is the head, with number 1.
  - same: 29-4, 29-7, 42-5, 51-1, 64-2, 79-1, 79-2, 79-10, 112-12, 141-8, 157-8, 157-11, 179-2, 248-6,
    263-11, 286-8, 370-2, 370-5, 382-9, 441-1, 441-4, 442-6, 469-9, 514-1, 514-5, 514-7, 542-6, 542-12,
    550-1, 550-7, 633-11, 674-5, 743-7, 757-9, 757-11, 757-12, 797-8, 877-8, 878-8, 887-3, 905-7, 972-10,
    1015-5, 1031-1, 1082-2, 1082-3, 1129-1, 1145-1, 1145-2 (442-6 counts one person of the same birth year
    with the other sex)
  - another: 45-2 (now unlinked)
  - unclear: 43-5, 45-4, 57-12, 64-9, 120-9, 120-12, 164-10, 309-1, 335-1, 346-4, 582-6, 583-6, 608-12,
    621-9, 624-12, 649-10, 675-11, 706-7, 853-2, 932-9, 1109-4, 1119-3, 1249-12
- *24 of the 400 without a match in which nobody recorded as still a member can be compared:* in 21 nobody is
  recorded so, in 289-4, 335-10 and 1099-9 one is, with a number the 2018-19 list does not have. Same
  family 0, another 11, unclear 13.
  - another: 27-10, 95-4, 423-11, 630-12, 668-9, 688-5, 810-6, 810-9, 932-2, 1129-6, 1129-11 (now unlinked)
  - unclear: 1-9, 60-1, 194-6, 221-9, 289-4, 335-10, 452-12, 461-4, 776-4, 843-2, 843-3, 859-12, 1099-9

## 6 Draft PR body

> **Mali 2021-22: 44 households linked, or not, by their people**
>
> Addresses #2425.
>
> Mali's 2021-22 households are linked to the 2018-19 household of the same number. For 44 of them the
> people say otherwise. The maintainer decided each by name.
>
> - 21 have the people of another number's household and now get its id in every table. 19 say so
>   themselves: the cover gives that number. The other two, 740-9 and 740-10, changed places.
> - 9 were not linked, because they are flagged "Non" (not a panel household), but have the people of
>   their own number. They are linked.
> - 2 lose their link. 684-1 has none of its number's 12 people. 1084-12 is one person who matches nobody.
> - 12 more lose their link because other people live there. In 11 the roster records nobody as still a member.
>   In 45-2 it records two, but a man born 1977 cannot now be a woman born 1974.
>
> 5,023 households are linked (before: 5,011) and 1,120 are not. Where a number is now another
> household's 2018-19 id, the household that has it today keeps its own `EHCVM21_` id.
>
> The script that writes the links no longer leaves out a link because the number is in use in
> 2021-22: the prefix has made that harmless. It refuses two households linked to one.
>
> 248 covers state another earlier number than the household's own. For most the people do not settle
> which is right, and those stay as they were. Households where nobody seems to remain wait for #2430:
> Mali's roster has no code for "gone", and birth years are too badly recorded to tell.
>
> `panel_weight` is unchanged: one ruling for all the EHCVM countries is pending.
>
> In a cold build only the ids of these 44 households change: no row or value moves, and the three earlier
> waves are untouched. Every Mali cache rebuilds once; no other country's does.
>
> Four older tests pin the checksum of `updated_ids.json`, so that nobody changes the approved links
> unreviewed. This change is the reviewed one, so they now pin the new file. What they check is the same.
>
> 🤖 Generated with [Claude Code](https://claude.com/claude-code)
>
> https://claude.ai/code/session_01HmzFWoGG8DRRg34nQsFnAE
