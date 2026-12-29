# Malawi incoming private transfers (GH #2276)

Search tier: ripgrep plus Git history. See STANDING.md §0.

## §1 Task

Serve Section X in IHS2 and the distinct P and O questions from IHS3
onward through private_transfers. Preserve original periods, components,
skips and uncertainty.

## §2 Existing machinery

- lsms_library/data_info.yml and the Uganda transfer implementation
  distinguish explicit No, unanswered gates and observed amounts.
  Ethiopia's gift questions use separate Food and NonFood columns with
  AmountRural, AmountUrban, AmountAbroad and SplitStatus. Nigeria carries
  Recipient and Routing. Use these same meanings here.
- Malawi/_/CONTENTS.org under #1275, the wave cs_i functions and
  Malawi/_/malawi.py carry the existing key and refreshment rules.
  Recipient references use the two roster identities of the later rounds.
- The shared derivations registry supports native inputs and a single
  household ID walk. currency.py and shared monetary flags convert
  reported local values while original inputs retain their currency.

## §3 Definitions

The early questionnaire asks one joint question, then separately values
cash, food and other goods. Later P source codes 101–103 ask separately,
exclude child remittances and split each gift across three places. O
preserves each nonresident child and distinguishes cash from goods.

## §4 Invariants

No P by O Cartesian joins. Never add a nonbank component or sum monthly
and annual amounts for the same transfer. No inferred recipient links or
sending arrangements. No source text in the served output. Explicit No
only permits a derived zero in the absence of competing evidence. Record
a skip when no child was listed and the household said it had none.

## §5 Reuse decision

Use ordinary YAML waves and a country formatting leaf. Stack sections,
build question keys, map the declared amounts and register each calculation.
Check recipient numbers against the released roster. Preserve source order
for a missing child line number without reusing respondent codes.

## §6 Rulings

On 27 December 2026 the maintainer chose all six waves, marked partial
sums of available gift parts and the stated annual amount before a monthly
amount. No annualization. Keep both inputs and distinguish amount conflicts.
The 2024 refreshment interviews belong to the cross-section. The earlier
plan said the P total was always blank for gifts. The release actually
has seven entries, detailed in the country notes.

### Phase 3 — verification

- `_question`, `_base`, `_respond` — OK (§§2–4). The 244,267 plain
  No responses affect only the gate they answer. None of the 38,343
  child-list skips produces a payment. Four out-of-list receipt gates
  are distinguishable from blanks.
- `_joint`, `_gifts`, `_recipient_keys` — OK (§§3, 5, 6). The 32
  incomplete X sums and 244 incomplete P sums use observed parts only.
  The six Yes answers without a goods value in X and four without
  any part in P have no sum. All 22,156 linked beneficiaries
  match the current roster. Three additional references remain unlinked.
- `_children`, `_child_cash` — OK (§§3, 4, 6). Retained two receipt
  questions for each of 63,832 child records. All 701 dual-period
  reports keep their annual amount. Nonbank details never replace a
  missing total.
- `_answers`, `private_transfers`, the formatting hook and declarations
  — OK (§§2, 5). Country and Feature agree on 359,309 distinct rows
  covering exactly the 71,954 sampled interviews across six waves.
  Only Malawi build fingerprints change.
- `_inputs`, `inputs_gate_zero`, `inputs_gift_parts`,
  `inputs_child_cash` — OK (§§2, 4, 6). The live tests in
  `tests/test_gh2276_malawi_transfers_live.py` reconstruct every served
  amount from the reported fields or an explicit negative answer.
