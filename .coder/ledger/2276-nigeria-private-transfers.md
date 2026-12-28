# Nigeria household and recipient transfers (GH #2276)

Searched development 5d46293a5 with git and ripgrep. GitNexus unavailable.

## §1 Task

Keep each monetary or in-kind receipt question at its original visit and
origin. Include the separate same-town household records in 2023Q3.
Preserve both statements of a gift, any foreign currency code, and
conflicting answers. No household aggregation or allocation to members.

## §2 Prior art

- The Uganda implementation `Uganda/_/uganda_transfers.py`, its
  `derivations.yml` and tests `test_gh2276_uganda_private_transfers*`
  establish `Response`, `gate-zero`, native replay and household keys.
  The Uganda gate covers both components. Here each detailed gate
  covers one. Tanzania's separate questions use `cash` and `in_kind`.
- `lsms_library/data_info.yml` and `currency.py` register the index
  (t, v, i, asked, transfer_obs) and local Cash and InKind. The framework
  supplies the native currency. Keep ForeignAmount outside conversion.
- `Nigeria/*/_/mapping.py:shocks`, `country.Wave.column_mapping` and
  `Wave.grab_data` show single and paired file routes. A wave hook can
  reshape native rows before the canonical index check, preserving both
  W5 grains without a many-to-many join. No existing Nigeria transfer hook.
- `Country.derivation_inputs` and `derivations.call_inputs` supply
  the panel ID walk and exact raw responses under the original names.

## §3 Definitions

STANDING.md §§3–4, CLAUDE.md, SkunkWorks/derived_values.org and
Nigeria/_/CONTENTS.org. Section 11 at W5 planting is Other Household
Income, with section 13 variable names. Codes 105 and 106 explicitly
exclude receipts in section 1E. The person key names the recipient.
A relative, association or bank through which money passed is a channel.
In the first form pp. 44–45 the second field in each pair is in foreign
currency even though both released amount labels say naira.

## §4 Invariants

Keep both gates on early interviews and preserve blanks. A broad No
skips both detailed questions. A broad Yes with two No answers cannot
support a zero. Only plain No supplies a derived zero, and only for the
covered component. Carry each positive, explicit zero, blank, currency
code and period without annualization, currency summation or guessing.
Never replace eligibility with an age test. Preserve every original
recipient and all household-only rows, including 68 same-town blanks.

## §5 Reuse and checks

Reuse paired YAML and `mapping.py` hooks, native household and member IDs,
the common response vocabulary and the registered gate-zero pattern.
Check native per-answer equality, unique keys, sample and roster coverage,
all 550 rows in the contradictory pairs, W1–2 two-currency reports, the
W3–4 different naira codes, channels with multiple selections, every
derived zero input and the other component remaining missing. Compare
Country, Feature, visit subsets, currency conversion and fingerprints.

## §6 Decision

On 2026-12-27 the maintainer approved all five visits, keeping the
W1 foreign amounts separate and W5 same-town questions distinct.
The 275 contradictory person records belong to 64 household-visits.
The separate W1 cash Yes with two explicit zeros retains both answers.
