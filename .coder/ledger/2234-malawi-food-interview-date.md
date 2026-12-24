# Prior-Art Ledger -- #2234 Malawi's recorded date of the food module

Base `b6fdf86d2`. Search tier: git + ripgrep. Inherits STANDING.md sections 2-4.

## 1 Task

Serve, on `interview_date`, the date the release gives for collecting the food consumption module, where a source states it. Visits, their keys and `Int_t` do not change.

## 2 Existing machinery

| Need | Anchor | Decision |
| --- | --- | --- |
| Visit rows | `Malawi/_/_malawi_interview_dates.py`, `local_tools.melt_visit_intervals` | Reuse. The melt drops other columns, so the food date is carried through it by source row. |
| Date parsing | `datetime_parse.parse_datetime` | Reuse, in the hook. A per-file override of a YAML `datetime:` spec is refused, and the two samples name the field differently. |
| Two source files | `dfs:` with `merge_on: [i]`, `merge_how: left` | Reuse. A food date without a visit row adds none. |
| Refresh copies, 2024-25 | `2024-25/_/mapping.py`, `ihps24_refreshed` | Reuse the agree-then-keep check, extended to the food date. |
| A name | canonical `data_info.yml`, #2231 (Uganda) | None exists or is proposed. New: `FoodInterviewDate`. |

## 3 Definitions

- `FoodInterviewDate`: the date the source gives for collecting the food consumption module. One per household, a day.
- What the source field is, by wave and sample: `Malawi/_/CONTENTS.org` and `docs/guide/recall.md`.
- Not used: `hh_g_start` (2013-14), which is the data-entry clock, a median 10 days later than the enumerator's date.

## 4 Invariants

No visit is added. Blank stays missing. A date far from every visit is served as recorded and counted. `interview_date` without the new column equals the base in keys and `Int_t`, and in `Derivation` outside two waves: 2010-11, where every row (15,518) names the derived date, and 2013-14, where the rows with a food date (7,964 of 7,970) also name the derived year.

## 5 Alternatives not taken

- A date per visit row, or an assignment to one visit: the food date can equal neither visit.
- A new table: the date is a fact about the interview.
- A per-row source flag: the source is fixed by wave and sample, and the 2016-17 panel is recognisable by its ids.

## 6 2013-14

The form records the module's day and month and has no year box. The year is the household's cover year, registered as `Malawi::interview_date::food-date-year-from-cover` and joined to any key the row already has with `derivations.union_keys`. The published consumption file's year of interview is read only to check it; the build stops where they differ. Alternatives: leave the wave out, or take the year from the consumption file.

## 7 2010-11, corrected in review

The first version said that 2010-11 has no date for the food module. The first pass listed the date and visit fields of the covers, the metadata files and the consumption files, and not those of the food files, so it missed `visit` in `hh_mod_g1.dta`. Looked for since in 2004-05: its food file, `sec_i.dta`, has no such field, and that wave had one visit.

Served as the registered derivation `Malawi::interview_date::food-date-of-named-visit`: the visit from the food files, its date from the cover. The visit is read in the wave's hook, because the food files are item-level and a `dfs:` merge would multiply the cover's rows; `inference_sources` (GhanaLSS 1998-99, 2005-06) keys the cache on the three files. An unreadable food file stops the build, because a hook's drop is not stamped (GH #675) and would be cached as an empty wave. The panel consumption file is a check, not an input: it differs for 4 households. Alternative: leave the wave out (revert the one commit).
