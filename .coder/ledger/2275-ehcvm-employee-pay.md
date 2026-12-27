# Prior-art ledger for EHCVM employee pay (#2275)

Search used ripgrep and git history. There is no local GitNexus index.

## §1 Task

Extend `labor` to the main and secondary job recorded in the past
twelve months in Burkina Faso, Mali and Niger in 2018–19 and 2021–22.
Keep both samples in Burkina Faso. Attach the worker's own status,
reported salary and period to the same person, job and interview.
Leave the seven-day activity table alone.

## §2 Existing machinery

| Reference | Use |
|---|---|
| `lsms_library/data_info.yml`, `labor` and `tests/test_gh2275_ethiopia_employee_pay.py` | Same job axis and period names as the Ethiopia implementation. The EHCVM asks for worker status directly. |
| `countries/Ethiopia/_/ethiopia_employee_pay.py` and `_/mapping.py` | Reuse the annual job labels, distinctions in earnings response and the table hook. The ESS codes and job screens do not apply here. |
| Each wave's `household_roster` in `_/data_info.yml` | Reuse all household and member mappings including the Burkina Faso cross section. Use the actual member key, never the work respondent. |
| `country.py`, `Wave.grab_data` and `Wave._merge_subframes` | Read the native fields with YAML. Combine the two files by person before making job rows. Require all fields for both jobs, even after a partial read. |
| `missing_codes.py`, `load_decisions` and `decode` | Apply the approved 9999 decision at source, scoped to salary. Keep the period. Native reads and the audit remain available. |
| `currency.py` and the guide on employee pay | Record XOF and retain the existing opt-in `ll.convert` route for `labor`. |
| `_build_registry.py`, `Wave._input_hash` | Check the shared hook and decisions invalidate the intended builds. Confirm with the fingerprint audit. |

## §3 Definitions in force

See STANDING.md §3, the three country notes, `docs/guide/missing-codes.md`,
the Ethiopia #2275 ledger and the two EHCVM household questionnaires.
Section 4B Q39, Q43 and section 4C Q57, Q58 identify the status and pay
period on each job. Q50 asks about a second job. A salary has its own
unit (week, month, quarter or year). The job window does not supply the
pay period. The employer and the status of the employee are distinct.

## §4 Invariants and assumptions

See STANDING.md §4. In Burkina Faso keep `CS_` apart from the 2021–22
panel and preserve the baseline roster's composite person key. In Mali
2021–22 a main-file left join loses two secondary records. Keep both.
Check all jobs against the roster and preserve collection phase `vague`.
Retain zeros. Keep the two positive amounts and two zeros outside
employee categories recoverable without reporting them as wages.
Preserve unclassified work. Never annualize a payment. Do not add
bonuses, food or benefits to it.

## §5 Reuse decision

Use declarative sources and a single EHCVM job hook for these three
countries. Do not add a second wage table or change currency defaults.
A 27 December 2026 maintainer ruling treats 9999 as missing on both
jobs. Of 3,208 such answers one has a period. The printed instructions
on neighbouring benefits alone cannot establish this salary code.
This decision is an inference. Leave all other questions alone.

## §6 Decisions and checks

The maintainer approved the two jobs, both rounds and samples, status
categories 1–6 as employees, separate treatment of conflicting entries
and the salary code above. Check the nine affirmative secondary screens
without a salary or worker status and the different wording of the
2021–22 secondary payment label against the questionnaire.

### Phase 3 — verification

Pending the source, cold, warm, pooled, regression and fingerprint checks.
