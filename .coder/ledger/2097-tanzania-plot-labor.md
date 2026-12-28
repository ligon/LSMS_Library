# Tanzania NPS plot labor by season (GH #2097 and #2258)

Search used ripgrep and Git at 5d46293a5, including the histories of
[the native members](2097-tanzania-nps-agriculture.md), [the gate decision](labor-gate-20261220.md)
and [the input table](tanzania-inputs-early.md). Paths below use `T` for
`lsms_library/countries/Tanzania`.

## §1 Task

Serve family and hired plot labor from sections 3A and 3B, starting with
rounds 2–4 and retaining both samples in 2014–15. Add round 1 under the
99-day decision and the short rains of both recent surveys. Keep existing
long-rains measures, report coverage, and make a served sum reproducible
from the survey's own questions.

## §2 Existing machinery

| Symbol | Source at base | Use and tests |
|---|---|---|
| `WaveSources.read`, `key_rows`, `SOURCES` | `lsms_library/source_access.py:369`, `T/_/tanzania_nps_plots.py:155,431` | Pinned releases, original keys and UPD corrections. Reuse under the #449 and #2097 tests. |
| `round_plot_features`, `season_years`, `add_season_year` | `T/_/tanzania_nps_plots.py:500,585,602` | Season membership and household year consensus. Reuse the #2284 rule. |
| `_round`, `_read`, `build_round_plot_inputs` | `T/_/tanzania_nps_inputs.py:390–454` | Model for five releases under four visits, named members and one ID walk. See `test_tanzania_early_inputs.py`. |
| `_clamp_days`, `plot_labor_for_wave`, `plot_labor_inputs` | `T/_/tanzania.py:1937–2171` | Reuse the modern producer and clamp. The #905 oracle and signed sums stay intact. The input reader knows only modern 3A. |
| `member_day_sum`, `gate_days`, `derivation_keys`, `plot_labor_inputs` | `lsms_library/labor_days.py:65,77,120,350` | Reuse gates and sums. Extend dispatch only for Tanzania. See `test_plot_labor_derivations.py` and `test_plot_labor_derivation_inputs.py`. |
| `_family_roster_days`, `plot_labor_for_wave` | `lsms_library/countries/Uganda/_/uganda.py:6150,6254` | Precedent for preserving a season and summing observed answers. Uganda has separate worker rows. |
| `_labor_days_by_source`, `total_labor_days` | `lsms_library/transformations.py:8440,8539` | Already sum across seasons. No stored household totals. |
| `format_id`, `get_dataframe`, `to_parquet`, `Country.derivation_inputs` | `lsms_library/local_tools.py:4797,2418,4554`, `lsms_library/country.py:4725` | Reuse normalization, source reads, private cache writes and panel walk. The #1287 and #1831 tests cover physical folders and publication. |

## §3 Definitions

Inherit [STANDING.md](STANDING.md) §§3–4. `lsms_library/data_info.yml:215–229`
keeps `season` and `source` on `plot_labor`. Follow the two season labels of
`plot_features`. The index before the sample join is
`(t, i, plot_id, source, season)`. Source is family or hired. A task's
worker days are additive. Hours, worker numbers and task wages are separate
answers. See [the field guide](../../examples/tanzania_nps/fields.md) and
`T/_/CONTENTS.org` on the original releases, #114, #449 and #2003.

## §4 Invariants

- Match original interview keys against the same round before walking IDs.
  Split-offs can repeat a historical household on several UPD lines.
  Distinguish Refresh and Extended by catalogue and member.
- A1(c) and Q5 count positive work even alongside a No. A No yields a
  keyed zero only over blank raw day cells. For a family this requires
  three explicit task negatives. No such gate exists in rounds 1–4.
  A stated zero is an answer. Blank slots contribute no days.
- #2116, ruling 13 on 23 December, says “leave the 99-day answers unserved.”
  Withhold exactly 99 in round 1 family and hired day cells. Preserve the
  other answers and distinguish a partial sum from complete withholding.
  Worker-ID 99 and amounts paid in shillings are separate questions.
- See `CLAUDE.md` on derivations. Keep every original question available
  at input grain, including omitted cells and conflicting answers. Preserve
  both #2003 file checks and the #905 numeric reducer. Avoid any refresh of
  comparison fixtures. Fingerprint every physical member.

## §5 Reuse decisions

Use the existing source bridge and year readers, shared gate helpers and
the modern per-wave builder. A country module is needed to select the
different 3A/B day and wage suffixes and expose survey-specific inputs.
A YAML mapping cannot validate the SDD companion row for row or choose
three versus four tasks. Wire the original rounds through one script and
the two recent waves through their own scripts. Keep one owned leaf per
physical folder. Preserve task and worker detail in the inputs and retain
the field guide's sex-order caveat for round 1.

## §6 Decisions to verify

Check the 2019–20 short-rains pairing, especially workers without days
and days without worker IDs. Check conflicts with short-rains eligibility
against the original 2B roster. The first-round sex-label disagreement
needs producer evidence before anyone assigns sex using those suffixes.
Do not introduce a new imputation.

### Phase 3 — verification

The December 27 decisions preserve reported days by plot and task where
worker and day positions differ in the 2019–20 short-rains time file. Keep
them unassigned to people and mark both mismatch directions. Of 31
affected plots, 7 hold 20 day entries without workers (66 days). The
other 24 lack a count for at least one worker, 16 of them for every
worker. The two files agree on 2,305 plot keys and 36 shared fields.
The existing 0–730 limit excludes two hired cells on one short-rains
plot. All original labor answers remain available, including amounts paid.

At 5c424bcea the tests in `test_tanzania_nps_labor.py` compared every
day, hour, payment, worker and gate in all 14 sample-season combinations
against the original members. The tests reconstructed both reported and
absent rows, all marks and the source of each answer. There are 64,919
unique Country and Feature rows, 32,207 family and 32,712 hired. All
match the panel sample and the plot-season with the same year or blank.
Of 925 incomplete rows, 864 have positive days, 8 have a partial sum of
zero and 53 lack a usable count. The 698 marked for excluded first-round
99s include 21 with no days left. No reported 99 in that round counts
toward a day sum. Payment amounts are independent of this rule.

The 234 rows with no cluster are from 49 Extended households with the
same gap in the sample (#323). Of 64,685 rows with a cluster, 72 in SDD
have no cluster attribute record. Cluster assignment is unchanged.
Strict reads reject requests including 2014–15 for a missing `v`.
This strict failure is new for labor because the old 2014–15 result
was empty. The base already raised the same error on the 134 missing
cluster entries in plot features and 226 in plot inputs for 2014–15.
Other waves pass. Ordinary reads preserve those 234 labor rows.

The clean-root builds of 5d46293a5 and 7040e1e3e compared all 30
Tanzania tables. Digests of keys, data types, values and missingness
match for the other 29 and for the old two-visit 3A projection sorted
on its keys (9,738 rows and 8,865 × 85 inputs, pooled and per visit).
The only subsequent registry change adds the Y5 3B scope to the two
flags that could apply there. Neither occurs in the held Y5 data.
At 5c424bcea cold Make and ordinary reads match on all 64,919 rows.
The eight derivation counts agree with their marks, including the
year-conflict entry without row marks. A mixed request followed by a
full request and all six single visits reproduced the same rows.

Checks on 5c424bcea passed 275 focused labor tests and a separate
811-test selection without survey inputs. The latter includes the
#1831 late-writer and #905 signed-sum checks. No fixture was refreshed.
Of 601 country table and 2,578 wave fingerprints, only Tanzania's 30
and 180 changed. All 56 transformation fingerprints were unchanged.
