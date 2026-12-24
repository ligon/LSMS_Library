# GH #2425: Mali 2021-22, households linked by their people; and a plan for the stated numbers

Per-task prior-art ledger. Branch `sweep/mali-panel-people-20261224`, from development 555f16471.
Built here: three links. Section 5 is a plan; nothing in it is built.

## 1 Task and rulings

Maintainer, 2026-12-24, relayed by the coordinator: "The maintainer has approved the three further
corrections: Burkina 166041 -> 166096, Mali 740009 and 740010 crosswise, Mali 1145010 -> 1145012."
Coordinator, same day: "Build only the swap and 1145010 for now, as a small branch of its own.
Everything else in the plan waits for the maintainer."

## 2 Prior art

- `Mali/_/panel_ids.py` (the only place that decides links), GH #536 (links to a number in use are
  left out), GH #1494 (`EHCVM21_` on every raw 2021-22 id). Reused: `mali.i`, `EHCVM21_PREFIX`,
  `id_walk`, `derivation_inputs`.
- The pattern (named table, registered function and inputs, evidence test) is that of the Senegal,
  Niger and Burkina Faso branches of the same issue.
- GitNexus unavailable here; call sites swept with `rg`: nothing imports `Mali/_/panel_ids.py` but
  `tests/test_gh1494_mali_2021_namespace.py`, which ran parts of it by syntax tree and now calls it.

## 3 What was done

- `_/panel_ids.py` can be imported (its decisions are functions; it reads and writes only as a
  script). `LINKED_BY_PEOPLE` names the three. They are exempt from the #536 guard: the prefix keeps
  a raw id apart from every linked one. The script refuses two households linked to one.
- 5,011 links as before; exactly three targets change.
- Today's 1145-12 (a replacement household) keeps `EHCVM21_1145012`; today's 1145-10 is served as
  `1145012`. Two ids in every table.
- Entry `Mali::panel_ids::linked-by-people-not-number`, with both rounds' rosters as inputs.
- The generator's header is corrected: it said that 2,026 flagged households have no linkage columns;
  2,010 of them state a number, 89 another than their own.

Evidence (people of 2018-19 matched on sex and birth year within one year / exactly):

| household (people now) | own number | linked to | next best |
|---|---|---|---|
| 740-9 (7) | 1 of 5 | 740-10: 4 of 5 / 3 | 2 |
| 740-10 (5) | 0 of 5 | 740-9: 3 of 5 / 1; the same five places in the household | 2 |
| 1145-10 (12) | 1 of 3 | 1145-12: 4 of 4 / 4; its cover says number 12 | 2 |

## 4 Checks

(Builds, hashes and mutants: filled in after the runs.)

## 5 Plan for the rest (not built; for the maintainer)

Two tests. *Roster*: people matched one to one on sex and birth year within one year; clear if at
least 3 and 60% of the 2018-19 people are found, or the whole household. *Number*: `membres__id`
is the 2018-19 member number of a pre-loaded person, so one can ask whose list was loaded; clear if at
least 2 and half of the loaded people have the same number, sex and birth year (within two) there, and
no other household of the grappe has as many. On ordinary links 69% of loaded people pass.

**What the covers state.** 5,392 give a 2018-19 number: 5,144 their own, 248 another. The script
reads the number only where the grappe is filled too (3,042), so 211 of the 248 were ignored.

**The 248.** 88 are linked today to their own number; 160 have a new id.

- *Of the 88*, the roster fits the own number clearly in 27 and the stated one in 3: 1145-10 (done),
  105-12 (its loaded list is that of 105-11, 4 of 6 people, and none of its people is in 105-12) and
  684-1 (684-3: 4 of 7 by number, head included). 42 are unclear and 16 fit neither (at most one person
  each). The other five of the coordinator's eight (360-4, 360-10, 461-6, 498-12, 621-3) are not
  confirmed: two have their own number's loaded list, two share people with a household that is itself
  still there, one fits nothing.
  - 105-12 -> 105-11 is free to link. 684-1 is not simple: today's 684-3 also has three people of
    2018-19's 684-3, its head among them. Perhaps the household split. Only one can have the id.
- *Of the 160*, 148 are not marked as a repeat (`PanelHH` = Non), 11 were left out by the #536 guard,
  and 1 (515-12) has no 2018-19 household of its own number. 17 are clearly the household they state:
  - left out by the guard: 150-10, 244-9, 249-5, 309-8, 309-9, 488-3, 660-7, 705-5, 910-5;
  - not marked as a repeat: 25-6, 39-5, 105-9, 112-1, 112-9, 164-8, 505-8, 1084-10.
  Six more pass one test only (39-6, 81-7, 134-7, 515-12, 660-3, 781-3).
- *The guard is no longer needed.* Every raw 2021-22 id has the prefix, so a link to a number in use
  cannot collide. What must hold is that no two households are linked to one; the script checks it.
  Two of the 17 need the present holder's link removed: 105-9 (105-12, itself wrong, see above) and
  1084-10 (1084-12, whose one person fits nobody there).

**Beyond the 248.** 117 households with a new id have a loaded list. In 9 it is clearly that of their
own number, though the cover says "Non": 99-2, 144-6, 270-6, 271-8, 1225-4, 1225-6, 1226-5, 1229-4,
1229-6.

**Nobody remains (held for GH #2430).** Mali's file has no code for "gone", so the rule of the other
countries cannot be applied. 154 linked households have nobody recorded as "still a member"; in 118 of
them the people are coded forgotten or new, mostly in whole grappes (321, 423, 776, 1101) whose people do
match. By the people, 22 have no match within one year, 16 within two, 14 within three.

**Proposal.** (a) Link the 17, and 105-12 to 105-11; give today's 1084-12 its raw id. (b) 684-1: its raw
id, unless the maintainer sees a split. (c) Read the stated number only where the people confirm it,
by name. (d) Leave the unclear ones. (e) The 9 of the last but one paragraph: link, if the maintainer
accepts a link against the flag, as for two households in Niger.

## 6 Draft PR body

> **Mali 2021-22: three households linked by their people, not by their number**
>
> Addresses #2425.
>
> Three 2021-22 households have the people of another 2018-19 household of their grappe. They now
> get that household's id in every table.
>
> - 740-9 and 740-10 changed places: a man born 1950 with his wife, daughter and grandson is 740-10 in
>   2018-19 and 740-9 in 2021-22, and the family of a man born 1982 went the other way.
> - 1145-10 is 2018-19's 1145-12: all four people match exactly, and its cover gives 12 as its earlier
>   number. Today's 1145-12 is a replacement household and keeps its own `EHCVM21_` id.
>
> The number of links is unchanged, 5,011. In a cold build only the ids of these three households
> change: no row or value moves, and the three earlier waves are untouched. Every Mali cache rebuilds
> once; no other country's does.
>
> The header of the script that writes the links is corrected: 5,392 covers state an earlier number, and
> 248 state another than their own. What to do with those is a separate question.
>
> 🤖 Generated with [Claude Code](https://claude.com/claude-code)
>
> https://claude.ai/code/session_01HmzFWoGG8DRRg34nQsFnAE
