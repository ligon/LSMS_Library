# Job screens and wage records

To find out whether someone reported a job, start with the question that
routes people into the job section. Its wording tells you which work and
which dates the answer covers. Use `employment_screens` for a person's
answers at an interview and [`labor`](feature.md#employee-pay-by-job) for
the details of each job.

One person can have several jobs, a job without pay information or no job
row at all. A missing row leaves the answer to the screening question
unknown until you check the source. In particular, a No about last week
can coexist with a paid job in the past year.

Keep three pieces of evidence separate.

| What to check | What it establishes |
|---|---|
| Roster and employment form coverage | Whether you can link the person and interview to a source record |
| Eligibility, routing and the recorded answer | Whether the question applied and which answer appears in the file |
| Job slot, status and payment | Which job the amount describes, including a reported zero or an expected payment |

Preserve blanks unless the routing identifies why an answer is absent.
Keep a recorded zero wage distinct from an absent job. For a pooled result
include `country` alongside the survey, interview, household, person and
job keys. A household identifier alone will duplicate payments when
several members work.

## Count people without a job record

In Mali in 2021–22, the labor table has no job for 28,865 roster
members. Of these, 22,530 have a recorded No to Section 4A question 27
on activities in the last 12 months. For the other 6,335 people, the
entire section is absent.

```python
import lsms_library as ll

mali = ll.Country("Mali")
answers = mali.employment_screens(waves=["2021-22"])
members = answers.loc[answers.OnRoster]
jobs = mali.labor(waves=["2021-22"])
people_with_jobs = jobs.index.droplevel("job").reorder_levels(members.index.names)
without_job = members.loc[~members.index.isin(people_with_jobs)]

no = without_job["EHCVM_s04q27"].eq(2)
absent = ~without_job.Section4APresent
blank = without_job.Section4APresent & without_job["EHCVM_s04q27"].isna()
print(len(without_job), no.sum(), absent.sum(), blank.sum())
```

The four counts are `28865 22530 6335 0`. A person with two jobs
enters the membership test once. Two people have only a secondary job
and answered No at Q27. A test for a main job alone would miss them.

* `OnRoster` marks the exact person keys in `household_roster` for the
  covered interviews. The employment file can include extra records.
  For example, a Nigeria 2012Q3 worker has a job and a native member
  line with all the selected roster fields blank.
* `SectionPresent` means at least one employment section has a row.
  The row can have every answer blank. In the second EHCVM round,
  `Section4APresent`, `Section4BPresent` and `Section4CPresent` describe
  three separate files. Those flags are missing in the first round,
  which has a combined file.
* The question columns carry a survey prefix and a source name.
  Check the questionnaire for that visit before interpreting a code.
  For instance, Nigeria's `NG_s3aq1` asks about age in 2012Q3 and
  outside work in 2013Q1. Missing cells in a pooled result also occur
  when a survey has no such question.
* Select questions by name. For example, if you request Malawi rounds
  out of chronological order, the column order can change after a
  later request adds more rounds to the cache.

## Compare coverage across surveys

`Feature` puts `country` first. Keep the named levels `t`, `v`, `i` and
`pid` together when matching people. Include missing clusters in any
grouping by cluster. In Tanzania in 2014–15, 392 roster members have
no cluster, including people with 79 recorded jobs.

```python
import lsms_library as ll

work = ll.Feature("employment_screens")(["Mali", "Niger"])
on_roster = work.loc[work.OnRoster]
coverage = on_roster.groupby(level=["country", "t"], observed=True).agg(
    members=("OnRoster", "size"),
    with_section=("SectionPresent", "sum"),
)
coverage
```

The two Niger waves have 74,160 roster entries. In 2021–22 another
5,326 entries link to the original member file but fall outside the
served roster. The membership question `EHCVM_s01q00aa` comes from
that member file. In Mali, 1,995 entries with no employment section
still have an answer to the membership question.

Across the seven panels, 221,250 of 1,134,759 roster entries have a
corresponding job record and 913,509 have none. Each visit counts
separately. These figures describe file coverage. Estimating employment
requires the eligibility conditions and reference periods for each survey.

The links below show how to check the source files. In
`employment_screens`, the prefix identifies the survey. For example,
`ET_s4q33` is Ethiopia's `s4q33`. The country notes list the fields
available for each visit.

| Survey | Where to find the original answers |
|---|---|
| [Ethiopia](#ethiopia) | Household Section 4, including the annual question and the released work indicator |
| [Malawi](#malawi) | Section E and the roster, with a check through `derivation_inputs` |
| [Burkina Faso, Mali and Niger](#burkina-faso-mali-and-niger) | Sections 4A through 4C, with a Mali example |
| [Tanzania](#tanzania) | Section E in the combined panel and the two later releases |
| [Nigeria](#nigeria) | Sections 3 and 4A at each planting and harvest visit |

## Count payments by country and visit

Use the job's own pay, period and status. In the seven surveys below,
Malawi records a count of period units and Nigeria supplies a count
of one for a stated unit. The other five surveys ask for pay per unit.
Requiring a filled `EarningsCount` everywhere would drop those five.

```python
import lsms_library as ll

panels = ["Burkina_Faso", "Ethiopia", "Malawi", "Mali", "Niger", "Nigeria", "Tanzania"]
jobs = ll.Feature("labor")(panels)
needs_count = jobs.index.get_level_values("country").isin(["Malawi", "Nigeria"])
period = jobs.EarningsUnit.notna() & (~needs_count | jobs.EarningsCount.gt(0).fillna(False))
amount = jobs.Earnings.notna()
usable = amount & period & jobs.EmploymentStatus.notna()
flags = amount.to_frame("amounts").assign(
    zeros=jobs.Earnings.eq(0).fillna(False),
    with_period=amount & period,
    with_period_and_status=usable,
)
counts = flags.groupby(level=["country", "t"], dropna=False, observed=True).sum()
counts
```

Across 33 country-visits, 259,658 job rows contain 74,062 wage amounts,
including 1,418 zeros. Of these amounts, 72,571 have a period and
72,554 have both a period and a status. These are counts of job records.
Some forms allow a worker to report expected pay. Before calculating a
rate, check the worker category, payment question, currency, period
and any period flags. Keep allowances and payments in goods separate.

## Ethiopia

For a quick check, compare `ET_s4q33` with `ET_s4q33b` in 2018–19
and 2021–22. In earlier waves, `ET_hh_s4q04` through `ET_hh_s4q08`
record hours worked during the week. A zero is a recorded duration.
Under [the missing-code decision](https://github.com/ligon/LSMS_Library/issues/2161)
three 99s in `ET_hh_s4q05` are missing. The 98s remain. Use
`ET_hh_s4q09` and `ET_hh_s4q20` for the earlier annual questions.

Section 4 of the household questionnaire contains the original screens.
Use the survey's own household and person keys for the read. Apply the
household correspondence once when matching these records to the roster.
Waves 2 and 3 use the identifiers ending in `2`.

```python
import lsms_library as ll
from lsms_library.local_tools import format_id, id_walk

et = ll.Country("Ethiopia")
roster = et.household_roster().reset_index()
jobs = et.labor().reset_index()
key = ["t", "i", "pid"]


def wage_screens(wave):
    n = ["2011-12", "2013-14", "2015-16", "2018-19", "2021-22"].index(wave) + 1
    suffix = "2" if n in (2, 3) else ""
    hh, person = "household_id" + suffix, "individual_id" + suffix
    if n <= 3:
        cols = ["hh_s4q01", "hh_s4q07", "hh_s4q09", "hh_s4q20"]
        slots = ["main_12m", "secondary_12m"]
    else:
        cols = ["s4q00", "s4q10", "s4q12", "s4q16", "s4q23", "s4q33", "s4q33b"]
        slots = ["main_12m"]
    raw = et[wave].sources.read(f"Data/sect4_hh_w{n}.dta", columns=[hh, person, *cols])
    people = raw[cols].assign(
        t=wave, i=raw[hh].map(format_id), pid=raw[person].map(format_id),
    )
    section = id_walk(people.set_index(key), et.updated_ids, state="raw")
    members = roster.loc[roster.t == wave, key + ["Age"]].set_index(key)
    rows = members.merge(section, how="outer", left_index=True, right_index=True,
                         validate="one_to_one", indicator="coverage")
    rows = rows.join(et.sample()[["v"]], on=["i", "t"], validate="many_to_one")
    for slot in slots:
        rows[slot] = rows.index.isin(jobs.loc[jobs.job == slot].set_index(key).index)
    return rows


data = wage_screens("2018-19")
data.groupby(["s4q33", "s4q33b", "main_12m"], dropna=False, observed=True).size()
```

The example compares the annual answer, the released indicator and the
presence of a main job in 2018–19. The `coverage` column distinguishes
roster members from the 94 Section 4 records in 2011–12 without a match
in the served roster. Keep `left_only` records when counting the roster
population. They have no Section 4 record and cannot supply a No.

**2011–12 to 2015–16.** Q9 and Q20 ask about main and second paid jobs
outside the household in the previous 12 months. They include part-time
work and exclude temporary work. Code 1 means Yes and 2 means No. A
No at Q9 routes past Q20. Preserve any recorded Q20 answer. After a
Yes at Q9, 23 people have a blank Q20. Eleven of them have a second
job row supported by other details. The remaining twelve lack that
evidence.

**2018–19 and 2021–22.** Only the main job slot is available. Keep the
annual question `s4q33` alongside `s4q33b`, the released indicator that
`labor` uses. Q10 and Q12 cover the last seven days. Q16 and Q23 guide
the interview.

| Wave | Released No at Q33b | Also No at Q33 | Q33 blank |
|---|---:|---:|---:|
| 2018–19 | 20,607 | 18,009 | 2,598 |
| 2021–22 | 16,990 | 16,990 | 0 |

A blank Q33 can also accompany a paid job. In 2018–19, 291 people
reported temporary, casual or part-time work at Q10, answered No at
Q12 and had a blank Q33. All 291 have a Yes at Q33b, an employer and
a wage. The file cannot establish that all of those wages were for
temporary work.

## Malawi

Section E asks about wage employment in the past 12 months. For the
main answer in `employment_screens`, use `MW_e18` in 2004–05, `MW_hh_e18`
in 2010–11 and `MW_hh_e06_4` from 2013–14. Use `MW_hh_e32` for the
second job from 2010–11. In 2010–11, `MW_B_visit` identifies the roster
visit and `Visit` identifies the work section's visit. In 2019–20 and
2024–25 the form asks about the purpose of production both for current
farm work (`MW_hh_e07a_1`) and for people temporarily absent from it
(`MW_hh_e15_4`).

To check how the wage records were built, read the original screening
answers through `derivation_inputs`. Use an outer join to see people
missing from either source.

```python
import lsms_library as ll

mw = ll.Country("Malawi")
inputs = mw.derivation_inputs("Malawi::labor::wage-job")
wave = inputs.index.get_level_values("t")
answers = inputs[["visit", "qx_type", "interview_status"]].copy()
answers["main"] = inputs.hh_e06_4.where(wave >= "2013-14", inputs.hh_e18)
answers["main"] = answers.main.where(wave != "2004-05", inputs.e18)
answers["check"] = inputs.hh_e18.where(wave == "2013-14")
answers["second"] = inputs.hh_e32

key = ["t", "i", "pid"]
people = mw.household_roster().reset_index().set_index(key)
screens = people[["Age", "v"]].merge(
    answers, how="outer", left_index=True, right_index=True,
    indicator="coverage", validate="one_to_one",
)
jobs = ll.Feature("labor")(["Malawi"]).reset_index()
for slot in ("main_12m", "secondary_12m"):
    held = jobs.loc[jobs.job.eq(slot)].set_index(key)
    screens[slot] = screens.index.isin(held.index)

no_row = screens.loc[~(screens.main_12m | screens.secondary_12m)]
no_row.groupby(["coverage", "main"], dropna=False, observed=True).size()
```

`coverage` shows a match (`both`), a roster member without a Section E
record (`left_only`) or a Section E record without a roster match
(`right_only`). Across the six waves from 2004–05 to 2024–25, 305,068
roster records have neither job slot. The main answer is No on 264,586
and blank on 40,281. The other 201 have no matching Section E record.
The outer join also retains four Section E records from 2004–05 with
valid household and person keys but no roster match. Two have a No at
the main wage question and two have a blank. In `employment_screens`
all four have `OnRoster=False` and `SectionPresent=True`. None has a job
record.

Read `main` and `second` as 1 for Yes and 2 for No. The 2004–05 form
has no second wage question. In 2013–14, `check` is an enumerator check
of the main answer. Of 1,399 Yes answers, 1,382 agree with that check,
15 have a No on the check and two have a blank check.

Two routing exceptions matter in 2010–11.

- The age exclusion mark `MW_hh_e02` comes from `hh_e02` in
  `Data/Full_Sample/Household/hh_mod_e.dta`, outside the derivation
  inputs. All 9,070 records with this mark have a main No. The recorded
  code alone cannot establish that the interviewer asked the question.
- A main No should skip the second wage question. Even so, the file
  records 43,079 second No answers and 12 second jobs with positive
  wages after a main No. Filtering on the main answer alone would
  discard those wages.

## Burkina Faso, Mali and Niger

The 2018–19 and 2021–22 EHCVM surveys ask about work over several
periods. In Section 4A, a No at Q27 means the person reported none of
the listed activities in the past 12 months. A person who already
reported work can skip this question. In Section 4B, Q50 asks about
**another** job over those 12 months. A No leaves the main job in place.

Start with the original roster for Mali in 2021–22. Keep an indicator
for each section to distinguish a missing section from a blank answer.

```python
import lsms_library as ll

sources = ll.Country("Mali")["2021-22"].sources
key = ["vague", "grappe", "menage", "membres__id"]


def section(name, *questions):
    path = f"Data/{name}_me_mli2021.dta"
    rows = sources.read(path, columns=key + list(questions))
    return rows.set_index(key, verify_integrity=True)


people = section("s01")
for name, fields in [
    ("s04a", ["s04q27", "s04q28a", "s04q28b"]),
    ("s04b", ["s04q50"]),
    ("s04c", ["s04q57"]),
]:
    part = section(name, *fields)
    people[name] = people.index.isin(part.index)
    people = people.join(part, how="left", validate="one_to_one")

no_listed_activity = people["s04q27"].eq(2)
no_second_job = people["s04q50"].eq(2)
absent_4b = ~people["s04b"]
blank_in_4b = people["s04b"] & people["s04q50"].isna()
```

The roster has 43,472 entries. There are 22,532 No answers at Q27 and
12,549 at Q50. Section 4B is absent for 28,867 people. Every person
with a 4B record has an answer at Q50. Two people answered No at Q27
and have a second job status in 4C without a 4B record. Keep that
evidence. Q28b, on the Yes branch of Q27, can also disagree with Q50.
Its code for no second job is 6 in Niger in 2018–19 and 9 in the other
releases. Keep both answers.

The example works in the survey's own identifiers. Match those to the
library's household and person identifiers before joining to `labor`.
Three differences matter when adapting the example.

- The 2018–19 releases combine the three sections in `s04` and use
  `s01q00a` as the member number.
- Burkina Faso's 2021–22 panel and cross-section have separate folders.
  Both use `pid`. Include the sample when linking records.
- In Niger in 2021–22, check keys before indexing Section 4A. Of 44,619
  records, 299 lack a member key. Another 240 have complete keys but
  belong to 48 households absent from the cover, weights and member
  files. All 539 have blank answers. The original roster has 44,080
  entries including 5,326 absent from the served roster. Check answers even
  when `working_age` is False.
  Among people with a served age below five, 335 in 2018–19 and 152 in
  2021–22 have three recorded No answers to weekly Q6, Q7 and Q8.
  In all those cases the stated age is blank and the calculated age
  is at least four and below five.

Across both rounds and all three countries, 172,126 people in the
served rosters have no job row. Q27 has 110,914 No answers and 54,877
blanks among them. The other 6,335 have no matching 4A section. Keep
the weekly and annual answers separate when counting people who worked.

## Tanzania

Section E has separate seven-day and annual wage questions in the
first four rounds. In 2019–20 and 2020–21, Section E1 uses the recent
period to route respondents into the main job questions. Section E2
asks separately about working as an employee in the last 12 months.
It contains no job link, wage or pay period. Keep the second job's answer separate.
In 2010–11 it refers to the past 12 months. The other rounds with
a second job question leave its period unspecified.

To check the questions that lead to the wage details, read the combined
panel file once. It already includes the Extended and Refresh samples
for 2014–15. Read E1 in the two later rounds separately. The calculation
below excludes the independent E2 activity questions.

```python
import pandas as pd
import lsms_library as ll
from lsms_library.local_tools import format_id, id_walk

tz = ll.Country("Tanzania")
key = ["t", "i", "pid"]
parts = []


def section(rows, wave, hh, person, fields):
    answers = rows[list(fields)].rename(columns=fields)
    answers = answers.assign(
        t=wave, i=rows[hh].map(format_id), pid=rows[person].map(format_id),
    )
    return answers.set_index(key, verify_integrity=True)


panel = tz["2008-09"].sources.read("Data/upd4_hh_e.dta")
early = {"he_04": "any_work", "he_33": "return_to", "he_24": "week", "he_25": "year"}
for n, wave, fields in [
    (1, "2008-09", early),
    (2, "2010-11", {**early, "he_62": "second"}),
    (3, "2012-13", {"he_20": "week", "he_08": "year", "he_38": "check", "he_61": "second"}),
    (4, "2014-15", {"he_17": "week", "he_05": "year", "he_37": "check", "he_61": "second"}),
]:
    rows = panel.loc[panel["round"].eq(n)]
    parts.append(section(rows, wave, "r_hhid", "UPI", {"he_01": "age5", **fields}))

for wave, file, hh, person in [
    ("2019-20", "HH_SEC_E1.dta", "sdd_hhid", "sdd_indid"),
    ("2020-21", "hh_sec_e1.dta", "y5_hhid", "indidy5"),
]:
    rows = tz[wave].sources.read("Data/" + file)
    fields = {"hh_e01_1": "age5", "hh_e03": "week", "hh_e28": "check", "hh_e45": "second"}
    parts.append(section(rows, wave, hh, person, fields))

answers = id_walk(pd.concat(parts), tz.updated_ids, state="raw")
people = tz.household_roster().reset_index().set_index(key)
screens = people[["Age", "v"]].merge(
    answers, how="outer", left_index=True, right_index=True,
    indicator="coverage", validate="one_to_one",
)
jobs = ll.Feature("labor")(["Tanzania"]).reset_index()
for slot in ["main", "secondary"]:
    held = jobs.loc[jobs.job.str.startswith(slot)].set_index(key)
    screens[slot + "_row"] = screens.index.isin(held.index)

no_job_row = screens.loc[~screens.main_row & screens.coverage.eq("both")]
no_job_row.groupby(["t", "week", "year"], dropna=False, observed=True).size()
```

Code 1 means Yes and 2 means No on the wage screens. The 15,741
person-rounds with a main job include all 702 with a second job.
The other 97,143 roster entries have the following answers on the forms
that collect wage details.

| Main wage questions | Roster members without a job row |
|---|---:|
| Both answers No in the first four rounds | 43,065 |
| Weekly blank and annual No in 2010–11 | 7,176 |
| Weekly No on E1 in the last two rounds | 20,849 |
| No answer recorded on the main wage questions checked here | 26,053 |

Of the last group, 17,528 have a No on the age check and 889 have a
blank age check. The 2008–09 form routes 6,881 past both questions
after a No on both `he_04` and `he_33`. The remaining 755 pass the
age check and have no clear reason for the blanks.

In 2010–11 the [household questionnaire](https://microdata.worldbank.org/catalog/1050/download/30525#page=15)
routes people from the date of last paid work to the annual wage
question. The [interviewer manual](https://nbs.go.tz/nbs/takwimu/nps/Wave2/Interviewer_Manual_NPS_Y2__English_.pdf#page=41)
skips it on that route. The file contains 112 Yes and 7,174 No answers
for people with a component of the date recorded on this route.
Keep the answers and leave unresolved blanks open.

The [2012–13 form](https://www.nbs.go.tz/nbs/takwimu/nps/wave3QandD/NPSHouseholdQY3.pdf#page=15)
asks about unpaid apprenticeships separately. The
[2014–15 form](https://microdata.worldbank.org/catalog/3455/download/46557#page=16)
includes unpaid apprenticeships in Q4ab and Q8ab. A Yes can therefore
have a different meaning across the two rounds.

In both rounds `check` codes one Yes as 1, two as 2 and neither as 3.
For 76 people a Yes coexists with code 3 and no job
details. They have a `ScreenOnly` row in `labor` with status and pay
unknown. In the last two rounds the check repeats the seven-day
question. In 2019–20 this covers the last seven days, including paid
apprenticeships. The 2020–21 form asks about at least one hour working
for someone else for pay last week, with start and end days specified.
Use `main_7d` to select the weekly question. Check the job's own status
before counting an employee.

### Compare the two reference periods

In the later waves the annual question about working for a wage or
salary includes paid apprenticeships. See Section E2 in
[2019–20, p. 24](https://microdata.worldbank.org/catalog/3885/download/54804#page=24)
and [2020–21, p. 23](https://microdata.worldbank.org/catalog/5639/download/60752#page=23).
You can compare those answers with the weekly question in
[2019–20, p. 17](https://microdata.worldbank.org/catalog/3885/download/54804#page=17)
and [2020–21, p. 16](https://microdata.worldbank.org/catalog/5639/download/60752#page=16).

```python
import lsms_library as ll

tz = ll.Country("Tanzania")
answers = tz.employment_screens(waves=["2019-20", "2020-21"])
members = answers.loc[answers.OnRoster]
week = members["TZ_hh_e03"]
year = members["TZ_hh_e203"]
annual_only = week.eq(2) & year.eq(1)
weekly_only = week.eq(1) & year.eq(2)
print(annual_only.sum(), weekly_only.sum())
```

Of the 20,849 weekly No responses above, 2,219 have a Yes over the
year, 18,629 have a No and one has a blank. A further 233 people
report a Yes for the week and a No for the year. The library keeps
each answer, including those discrepancies. The 2,219 annual Yes
answers provide evidence of work despite the absence of a job row.
Across both waves, the annual item has 5,093 Yes answers, 18,862 No
answers and 5,224 blanks. These counts include a 2019–20 form with
both answers blank and no match in the served roster. The code above
counts only roster members.

## Nigeria

Use each interview's quarter as `t`. A planting and a harvest visit
can share a household and person identifier. Compare each one with
the roster for that visit. The earlier and later forms have different
question numbers and files. Among the 221,195 roster entries with no
job row, 27,127 lack an employment section. Among the rest, 146
report outside work in the past week.

```python
import lsms_library as ll
from lsms_library.local_tools import format_id, id_walk

ng = ll.Country("Nigeria")
key = ["t", "i", "pid"]
roster = ng.household_roster().reset_index()
jobs = ng.labor().reset_index()
sample = ng.sample()[["v"]]
later = "1 4 14 21 22a 22b 38 42 51 53"
forms = {
    "2010Q3": ("sect3_plantingw1", "s3q", "1 4 5 6 7 12a 12b 24"),
    "2011Q1": ("sect3a_harvestw1", "s3aq", "1 2 3 4 9a 9b 21"),
    "2012Q3": ("sect3a_plantingw2", "s3aq", "1 4 5 6 7 12a 12b 25"),
    "2013Q1": ("sect3a_harvestw2", "s3aq", "1 2 3 4 9a 9b 21"),
    "2015Q3": ("sect3_plantingw3", "s3q", "1 4 7 12b1 25"),
    "2016Q1": ("sect3_harvestw3", "s3q", "1 4 7 12b1 25 41 42"),
    "2018Q3": ("sect3_plantingw4", "s3q", "1 4 12b1"),
    "2019Q1": ("sect3a_harvestw4", "s3q", "1 4 12b1"),
    "2023Q3": ("sect4a_plantingw5", "s4aq", later),
    "2024Q1": ("sect4a_harvestw5", "s4aq", later),
}


def work_questions(t):
    file, prefix, suffixes = forms[t]
    fields = [prefix + q for q in suffixes.split()]
    raw = ng[t].sources.read(file + ".dta", columns=["hhid", "indiv", *fields])
    x = raw[fields].assign(t=t, i=raw.hhid.map(format_id), pid=raw.indiv.map(format_id))
    x = id_walk(x.set_index(key), ng.updated_ids, state="raw")
    members = roster.loc[roster.t == t, key + ["Age"]].set_index(key)
    rows = members.merge(x, how="outer", left_index=True, right_index=True,
                         indicator="coverage", validate="one_to_one")
    rows = rows.join(sample, on=["i", "t"], validate="many_to_one")
    held = jobs.loc[jobs.t == t].set_index(key)
    for slot in held.job.unique():
        rows[slot] = rows.index.isin(held.index[held.job == slot])
    rows["no_slot"] = ~rows.index.isin(held.index)
    return rows


rows = work_questions("2019Q1")
without_job_row = rows.loc[(rows.coverage != "right_only") & rows.no_slot]
without_job_row.groupby("s3q12b1", dropna=False, observed=True).size()
```

The flags `main`, `second` and `annual` show which jobs have a row in
the table. Only the flags for job slots available in that interview
appear. For the Yes/No questions, 1 means Yes and 2 means No.

In 2019Q1, 25,032 roster members have no job row. The main check
`s3q12b1` has 21,776 No answers and 3,256 blanks for this group.
All 3,256 have a No on the age check. In 2018Q3 seven people pass
the age check and still have a blank. Although the 2018Q3 label sounds
like a question about past work, the form uses a check of Q4. All
27,607 entries agree with Q4, including the blanks.

Across the ten visits, 221,195 roster entries lack a job row. Of these,
27,127 have no employment section record. On the seven-day outside-work
question, 146 have a Yes, 168,144 a No and 25,778 a blank. Use Q1
for 2011Q1 and 2013Q1 and Q4 for the other visits. Keep the answers
separate from the job slots. In 2012Q3 one job without any pay
information has no match in the served roster. The selected roster
fields are all blank in the source. The outer join keeps that job.

In 2010–11 and 2012–13, Q7 at planting and Q4 at harvest check for
**any** work in the past week. A No can lead to the date of last
work (Q12 or Q9). Check Q24 at planting in 2010, Q25 at planting in
2012 and Q21 at both harvest visits for a second job.

In 2015–16, Q12b (`s3q12b1`) asks directly at planting and checks
Q4 at harvest. Four people have a payment with a blank Q12b at
planting. Read Q25 separately for the second weekly wage job. Only the
harvest visit has an additional annual slot. A Yes at Q41 skips Q42.
After a No at Q41, Q42 records 94 Yes, 21,705 No and 12 blanks.

In 2023Q3 and 2024Q1 check the temporary absence questions Q22a and
Q22b after Q21. Even among the people with Q21 code 1 (no type of
work), 125 and 118 have a main job row in the two visits. Q38 indicates
multiple jobs for 1,512 and 851 people, respectively. Only the main
job has a slot in `labor` for these visits. Q42 gives the status on
that job. Q51 checks for employee or apprentice status. A No at Q51
occurs on 14,044 retained family or business jobs and 30,823 records
with no job slot. Keep the separate answer about apprenticeship at
Q53.

For this comparison use the `NG_` columns of `employment_screens` or the
original files. In the last wave, the 529 Yes answers at `NG_s4aq22`
match the people with a Yes on either absence question, despite the
label “did not work”. `people_last7days` uses only one visit per wave
and applies an age rule to the answers.
