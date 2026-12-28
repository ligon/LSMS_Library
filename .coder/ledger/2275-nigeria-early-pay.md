# Nigeria W1–3 jobs and their own payment periods (GH #2275)

Follow-up to the 2018–19 and 2023–24 implementation, reviewed at
bfe3c7cb3 using git and ripgrep. GitNexus unavailable.

## §1 Task

Keep planting and harvest, main and second jobs, other forms of payment
and uncertain employee status separate. Keep access to all original
numeric fields, including the people without a job block.

## §2 Prior art and callers

- See 2275-nigeria-employee-pay.md. The existing Nigeria helper's labor,
  labor_inputs and _payment distinguish separate payment periods,
  explicit zero, skipped questions and an absent value. The W4 and W5
  wave hooks and test_gh2275_nigeria_employee_pay* are the direct callers.
  The guide and country notes document the raw ID walk.
- Wave.column_mapping in country.py handles per-file column overrides,
  including entire question-number changes between two visits. Wave
  hooks in Nigeria/*/_/mapping.py consume the paired data frame.
- lsms_library/data_info.yml, currency.py, the Ethiopia and EHCVM
  implementations and the tests for GH #2275 and #2480 establish the job
  key, native units, nullable status code and original currency behavior.
  Keep Nigeria-specific responses in the country scheme.

## §3 Definitions

STANDING.md §§3–4, CLAUDE.md, Nigeria/_/CONTENTS.org on the direct
seven-day participation series, sampling and W4–5 pay. The earlier
questionnaires vary within a folder. In 2011Q1 the two employer lists
differ within the interview. An answer to a broad work screen does
not identify the status on an individual job.

## §4 Invariants

Retain all reported amounts and their own periods, including zeros,
conflicts, missing gates and missing units. Each amount appears in
one role only. Never reconstruct a missing employer, period or wage.
No conversion or annualization. Preserve the recent four visits,
other providers, household IDs and the sample cluster link.

## §5 Reuse and checks

Reuse the Nigeria labor hook, original inputs, payment helper and
country declarations. Test live source equality at every job, both
interfaces, paired-file overrides, empty screens, affirmative screens
without details, off-route amounts, employer code changes and both
periods. Compare the later visits before and after, pooled with Niger
in each order, and check fingerprints.

## §6 Decisions

On 27 December 2026 the maintainer approved 5,275 W1–2 payments and
16 explicit first payments awaited. Keep the other payments separate.
In W3 retain all 2,516 weekly amounts, with the four screenless amounts
flagged and their status unknown. The nine conflicting weekly employer
write-ins keep wages and apprenticeship answers with uncertain status
and a flag, with source wording kept outside the public table.
Use a distinct annual slot for the 94 affirmative Q42 answers. Compare
the printed Q48 list and the released list on each annual job. They
agree on employee status for codes 1–8.

On 28 December 2026 UTC the maintainer approved inferring one religious
employer and ten self-employed jobs among the eleven Q48 code 9 jobs.
Both groups include a reported zero. Retain both lists. Follow the
Derivation column, country registry and original-name replay conventions
in derivations.py and docs/guide/derivations.md. The inputs reader
returns the original Q42, Q43b, Q48 and Q49a/b. The inference depends
on the disputed occupation group, independently of payment amounts.
Prior interviewed visits and enterprise ownership validate the choice.
