# Prior-Art Ledger — #1996 Ethiopia food payments

2026-12-16. Search tier used: ripgrep + git history, per STANDING.md.

## §1 Task, restated

Audit the positive Q4 payments at native food-line grain in Ethiopia's five
waves. Separate zero from blank Q3 and measure the subset numerically equal to
Q2. Supply an explicit diagnostic that also works after the food tables warm.
Keep the acquisition build and derived expenditures intact.

## §2 Existing machinery

| symbol | path:line | what it does | tested? | reuse / extend / new |
|---|---|---|---|---|
| WaveSources.read | lsms_library/source_access.py:366 | declared source at native grain with numeric codes and column selection | yes | reuse |
| fn, myvars | lsms_library/countries/Ethiopia/*/_/food_acquired.py:8–22 | section 5A (W1–3) or 6A (W4–5) and operand names, executes build on import | tests/test_ethiopia_food_sources.py | mirror three selectors and test against scripts |
| food_acquired | Ethiopia/_/ethiopia.py:324–414 | #874 coerces Q2–6 and counts same-unit excesses and missing units before splitting sources | tests/test_ethiopia_food_sources.py | preserve |
| audit_quantities | lsms_library/quantity_audit.py:1036 | checks served quantities, lacks Q2 and direct raw-line pairing | yes | leave unchanged |
| food_expenditures_from_acquired | lsms_library/transformations.py:3893 | derives reported purchase money | yes | verify unchanged |

## §3 Definitions & conventions in force

- STANDING.md §3, lsms_library/data_info.yml:2010 and
  Ethiopia/_/data_scheme.yml:119–130 define the canonical acquisition.
- ERSS W1 interviewer manual pp. 36–37 (World Bank catalog 2053, download
  40404), cited in #1996, defines Q3 as consumed purchases within Q2. Q4 is
  their cost in birr. The same-unit excess interpretation in
  Ethiopia/_/CONTENTS.org:3541–3543 needs qualification for W1.

## §4 Invariants & assumptions

- Per STANDING.md §4 and Ethiopia/_/CONTENTS.org:3520–3553, count and
  report. Keep all payments, quantities and unit labels. Exact Q2–Q4
  equality is an overlapping subset and can be coincidental.
- The #874 warning runs in the wave process. The served split omits Q2.
  No warm-cache hit may trigger automatic raw reads for this diagnostic.

## §5 Reuse decision

| quantity | decision | reason |
|---|---|---|
| Native Q2, Q3, Q4 | reuse | WaveSources.read on the same three survey operands as #874 |
| Counts and positive ETB by Q3 status, including Q2 repeats | new | #874 compares physical amounts and units. Its nested checks never compare Q4. Run an explicit aggregate-only source audit, independent of L2. |

## §6 Open questions for the human

None for the audit. Survey evidence would be needed to revise individual bills.

---
### Phase 3 — verification

- audit_food_payments — OK (§2–5). Reads the three native operands,
  partitions payments by Q3 status and reports matches within each group.
- CONTENTS.org — OK (§3–4). Records the direct source counts and corrects
  the W1 stock interpretation. The existing #874 checks remain intact.
- Focused tests — OK (§2–5). Pin selectors, repeated calls, unchanged
  answers, exact coincidences and unavailable source behavior.
