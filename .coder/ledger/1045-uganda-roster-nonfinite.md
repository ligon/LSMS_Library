# Prior-Art Ledger — #1045 Uganda roster nonfinite inputs

**Search tier used:** ripgrep and exact Git trees. References the repository
baseline in [STANDING.md](STANDING.md), CLAUDE.md, and lsms_library/data_info.yml.

## §1 Task, restated

A value-labelled invented GSEC2 file takes the actual 2018–19 Wave roster
through the stock Stata decoder, which preserves the label `Inf`. Converting
that to an integer in the local Wave Age formatter aborts the whole roster
before it can be written. Treat nonfinite conversions like other unusable
individual components. This is not evidence about native frequencies or a
change to the roster's age-reference policy.

## §2 Existing machinery

| symbol | path | convention and evidence | decision |
|---|---|---|---|
| `Age(value)`, `household_roster(df)` | `lsms_library/countries/Uganda/{wave}/_/mapping.py` | Seven 2009–10 onward declarations receive `[h2q8,h2q9a,h2q9b,h2q9c]`. The earlier #1045 Uganda nominal-route inventory ran 98 invented cases through the real Wave formatters and roster hooks. | Reuse |
| `age_components` and four cleaners | `lsms_library/countries/Uganda/_/_age_helpers.py` | Intermediate list is part of the Wave formatter, even when day and month never change the final roster age. Invalid component carrier is `None`. Double conversion may raise `OverflowError` for infinity. | Extend only catch tuples |
| `run_household_roster`, `age_handler` | local helper above, `lsms_library/local_tools.py` | Existing valid reported age wins, else nominal wave start year minus admissible birth year, else missing. No `interview_date` is supplied. | Reuse |
| Direct `Age: h2q9` | `lsms_library/countries/Uganda/2005-06/_/data_info.yml` | Separate scalar source, does not use these cleaners. | Unchanged |

## §3 Definitions & conventions in force

Use the Uganda country notes (`lsms_library/countries/Uganda/_/CONTENTS.org`)
and each literal wave declaration. In particular, public household-cover
Gregorian dates and anthropometry Age_months do not define roster Age.
Stock cleaner sentinels and Uganda's English DOB month labels remain distinct.

## §4 Invariants & assumptions

Keep argument lists, source fields and casing, declared keys, anchor years,
finite and sentinel handling (including finite truncation), stock cache/write
logic, and returned age value/shape. A new actual interview timestamp or a
new DOB rule would require distinct ownership and review. No shared change.

## §5 Reuse decision

Use the existing `None` path for nonfinite conversions in all four cleaners.
Do not remove the day or month cleaner or rebuild the age handler.

## §6 Open questions for the human

None for the nonfinite conversion guard. Native prevalence was not measured.

### Phase 3 — verification

- Four cleaners — OK (§2, §4): narrowly admit `OverflowError` to the
  existing unusable-component path.
- Regression oracle — OK (§1, §4): invented Stata fixtures and exact
  Wave paths, plus representative finite intermediate compatibility checks.
