# Nigeria employee pay and the other jobs on the same form (GH #2275)

Git and ripgrep on development 5d46293a5. GitNexus unavailable.

## §1 Task

Expose the main job, pay, status and each payment's period at both visits
of 2018–19 and 2023–24. Distinguish owner and family earnings, a skipped
question, a missing amount and an explicit zero. Keep source screens
available even for people with no recorded job.

## §2 Prior art

- `lsms_library/data_info.yml` labor and the Ethiopian provider
  (`Ethiopia/_/ethiopia_employee_pay.py`, `tests/test_gh2275_ethiopia_employee_pay*`)
  supply the job key, separate responses and the payment vocabulary.
  Uganda and GhanaLSS have different job terms. Keep all their labels,
  dtypes and rates intact. GH #2540 uses a nullable employment code.
- `Nigeria/_/CONTENTS.org` #2188 and `_/people_last7days.py` establish
  the direct seven-day answers for one visit per wave. They do not
  identify the status on a particular job.
- `Wave.column_mapping` and `Wave.grab_data` in `lsms_library/country.py`
  and each Nigeria `mapping.py:food_consumed` pair the two visits under
  one wave folder. Reuse their YAML and data-frame hook pattern.
  `local_tools.df_data_grabber` supplies the member keys with `format_id`.
  No existing Nigeria labor hook or table uses that name.
- `feature._harmonize_country_frame` and `tests/test_monetary_columns.py`
  govern the pooled index and the existing currency policy (GH #2480).

## §3 Definitions

See STANDING.md §§3–4, CLAUDE.md and the Nigeria notes on visit-specific
samples, member IDs and work flags. W4 household forms pp. 14–16 / 22–25
and W5 pp. 59–61 distinguish a payment period from the activity window.
Use Q12b1 and Q15b1 in W4. Use Q42 in W5, independently of Q4 and Q53.
W5 Q47 asks for net profit in a household business. Q48–49 are additional
payments. In W4, Q23–24 asks only about goods and services at planting.

## §4 Invariants

Keep the household, member, visit, cluster and job together. No job inferred
from the follow-up screen alone in W5. Do not impute a frequency from the
amount or another component. Preserve the four-month wording on planting
Q49b code 6 in the W5 file and the three-month wording in the form.
Label each interval as one unit only where a period is recorded. NGN,
without automatic conversion. No changes to the seven-day tables or to
the other providers. Expect the Nigeria scheme to invalidate its caches.

## §5 Reuse and checks

Add the Nigeria declaration and wave hooks with a single country helper
for the two annual forms and their original inputs. Expose the two
nonemployee payments, the in-kind question and the mixed allowance
question separately. Test all four source files, each reported amount
and period, zero and skip counts, Q53 disagreements, both Q49b spellings,
employer codes, roster and sample agreement, subsets, both interfaces,
currency behavior, schema compatibility and cache fingerprints.

## §6 Decision

The 2026-12-27 ruling covers both visits of W4 and W5. W1–3 have earlier
job gates and disputed labels that need their own review. Keep the latter
records out of this release.
