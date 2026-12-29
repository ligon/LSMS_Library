# Employment screening answers in seven panels (GH #2275)

Search used ripgrep, Git history, the working question examples and
the country source reviews. Inherits [the standing baseline](STANDING.md).

## §1 Task

Add `employment_screens` to Country and Feature at person and interview
grain for Burkina Faso, Ethiopia, Malawi, Mali, Niger, Nigeria and
Tanzania. Keep recorded answers separate by item and period, including
second jobs and interviewer checks. Record whether the roster and each
relevant section supply a row. A roster member can have no job and a
person with a job can lack a payment.

## §2 Existing machinery

| Entry point | Existing test or use | Decision |
|---|---|---|
| `lsms_library/data_info.yml`, `Index Info` and column declarations | `people_last7days` and `household_roster` have this key. See `tests/test_gh2184_work_flag_dtype.py`. | Reuse the key, give the source questions their own table. |
| `Country._finalize_result` and `_join_v_from_sample` in `lsms_library/country.py` | The job examples in `docs/guide/job-screens.md` compare roster keys with the pay table after linking. | Use the normal identifier walk and cluster join once. Check missing clusters explicitly. |
| `Feature.__call__` and `_harmonize_country_frame` in `lsms_library/feature.py` | `bench/feature_audit/scan.py` and the pooled job example | Check exact person and answer coverage in both country orders. |
| `Wave.sources.read` in `lsms_library/source_access.py` and `local_tools.get_dataframe` | `tests/test_source_access.py` and the native roster and section examples | Use the same authorized sources and validate raw codes independently of the builders. |
| `ehcvm_employee_pay.py` and each country's employee pay or labor module | The #2275 job tests compare reported pay, status, payment period and retained slots with the forms. | Reuse the survey keys, release boundaries and source mappings. A table of retained jobs cannot supply the roster denominator. |
| `people_last7days` and `Malawi::labor::wage-job` | The first reports work indicators. The second exposes the underlying Malawi wage section at person grain. | Keep both interfaces intact. Preserve the original weekly questions and annual questions separately. |

## §3 Definitions

See `CLAUDE.md` under Derived Values and Grain, `data_info.yml` under
`labor` and `people_last7days`, and the per-country `CONTENTS.org`
questionnaire references. The screening response is the recorded code.
Source presence describes the result of matching keys. No response
comes from the existence of a job, the amount of pay or the absence of
a source row.

## §4 Invariants

* Each served roster key occurs exactly once. Check extra keys against
  native member records and count exclusions. No survey visit, sample
  component or panel split can supply another interview's answers.
* Preserve every reported code on the supported rows, even if another
  item appears to contradict it. For blanks, keep section coverage,
  routing evidence and the list of applicable questions by wave.
* Every supported job matches the same person at that interview. No
  added wages or zeroes. Keep the native period and form wording.
* Check ordinary, repeat, selected-wave and pooled reads. Expose no
  personal names, identifying write-ins, or additional geographic data.

## §5 Reuse

Use the ordinary country and wave paths, existing person identifiers,
and the survey's own samples. Register the new table at `(t, v, i, pid)`.
Use the native EHCVM cluster when matching the sections. Check that
`(t, i, pid)` alone identifies each person before caching the results.
The public cluster comes from `sample()` on each read.
The source tables have different questions and sometimes different
people. An outer join at reviewed keys can retain people absent from
the job table. Identify the served roster explicitly so that additional
source records leave the roster denominator reproducible.

## §6 Decisions

On 28 December the maintainer authorized the separate table across all
seven panels after source checks and review. There is no common rule
turning blanks into No, or non-employment into zero earnings.

The maintainer also chose to retain work forms with valid household
and person keys even when the roster omits the person. Mark these
`OnRoster=False`. Use `SectionPresent` to distinguish an empty form
from an absent form. Neither rule adds a person to the roster or a
row to `labor`.

### Phase 3 verification

Source replays cover 33 country-visits. The two orders of the seven
countries each returned 1,140,185 distinct keys and 347 columns.
Every country column matched in type, values and missingness. Fields
absent in a survey were blank on its rows. Of 1,134,759 roster
entries, 221,250 linked to a job at that interview and 913,509 had
no job record. All 259,658 jobs joined, including one in Nigeria
outside the served roster. The other 5,425 records outside the roster
had no job. A count of people needs `OnRoster` as a denominator filter.

The feature audit reported 32 warnings and no failures. Checks covered
cluster identity across waves, 392 people without a cluster identifier
in Tanzania, constant fields, Malawi's mapping warnings and differences
in the populations of the surveys. The pooled keys keep missing
clusters. Information from the roster can survive an absent work
section. For example, 1,995 Mali records still report membership.

Nine guide examples ran against the linked surveys. The independent
dependency check varied the fingerprint of each of 105 wave and
source-file combinations. Each change affected the corresponding
wave and country cache keys.

The combined test run caught a missing entry in `Feature Vocabulary`.
The matrix now assesses the coverage of screening questions separately
from jobs and weekly work. An undeclared cell requires its own evidence
before it can be classified as absent.
