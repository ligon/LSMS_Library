# Malawi annual wage jobs (GH #2275)

Search tier: ripgrep plus Git history. See STANDING.md §0.

## §1 Task

Serve Malawi Section E through Country and Feature labor for six survey
rounds. Keep the last wage, other payments and their separate periods on
the job that earned them.

## §2 Existing machinery

- Ethiopia/_/ethiopia_employee_pay.py handles main and secondary annual
  jobs. Follow its evidence rule and blanks. The Nigeria design uses
  EarningsCount, OtherPayCount and Apprentice.
- Malawi/_/CONTENTS.org under #1275 and #2295, the household_roster
  declarations and the wave cs_i mappings identify people. The 2013
  roster line and subsequent panel id_code differ from longitudinal PID.
- Malawi/_/malawi.py drops 2024 IHPS copies using the release's cover.
  Use that rule and include the cover in the wave dependencies.
- lsms_library/data_info.yml, the shared labor schema, and #2480 keep
  default currency conversion outside labor. missing_codes.py reads
  adjudicated tier B codes before the wage hook. derivation_inputs reads
  native values before walking the household index once.

## §3 Definitions

Section E asks about wage work over 12 months. E21 identifies the employer.
A positive screen, employer or payment supports employee status. Occupation,
industry or hours alone support a row with unknown status. The E06_4 answer
in 2013 precedes the enumerator check E18. Casual ganyu has a different
basis, and people_last7days includes it.

## §4 Invariants

Keep every job on a unique (t, i, pid, job) before sample supplies v.
Never infer a missing period count or annualize. A negative screen cannot
erase a payment. An allowance can include goods, and an apprenticeship
fee is an outflow. Existing seven-day activity and cash conversion rules
must be unchanged.

## §5 Reuse decision

Use a YAML block per wave, a country formatting leaf and only the existing
sample and roster key mappings. Extend the country schema for duration
checks, the second screen and visit metadata. Register the employment
status rule with original answers at person grain. Only E25 in the four
files that contain a 9,999 wage requires a tier B decision.

## §6 Rulings

The 27 December 2026 decision covers all six rounds, positive screens
without pay, sparse details, inconsistent checks, apprentices, and
preservation of every period. Infer missing for 16 wages of 9,999.
The separate allowance of that value stays as reported. See the country
notes for form pages, conflicts and counts.

### Phase 3 — verification

- `_members` and `labor_inputs` — OK (§§2, 4). Reused the roster keys,
  the 2024 panel cover and the native reader. All 324,801 retained
  Section E lines have distinct person and wave keys. The original
  payments include the 16 affected wages.
- `_job` and the employer labels — OK (§§3, 6). The two annual slots
  yield 19,918 main jobs and 262 second jobs, with all 301 apprenticeships
  retained. Seven records lacking evidence of status remain unclassified.
  The check field and the 20 inconsistencies remain identifiable.
- `_payment` and the four tier B decisions — OK (§§4, 6).
  `tests/test_gh2275_malawi_employee_pay_live.py` compares every wage and
  allowance, count and unit by slot with the original instrument fields.
  The 89 explicit zero wages and the separate allowance of 9,999 survive.
- `labor`, its formatting hook and the six wave declarations — OK (§§2, 5).
  All 20,180 jobs match the roster and have identical keys and wages in
  Country and Feature. The tests cover malformed rows and each period
  flag. Build hashes changed only in Malawi.
