# Prior-art ledger for #2276, Tanzania transfers received

Search tier used was ripgrep and Git. GitNexus was unavailable.

## §1 Task

Add the five released NPS Section Q receipt modules to the registered
`private_transfers` table, through Country and Feature. Preserve the
2010–11 domestic combined amount separately, each later sender line, and
the original evidence behind a zero derived from a No.

## §2 Existing machinery

| Symbol | Source | Evidence and decision |
|---|---|---|
| `transfer_responses` and `inputs_gate_zero` | Uganda/_/uganda_transfers.py lines 79, 106 | The tested precedent for joint gates in test_gh2276_uganda_private_transfers.py. Tanzania also asks separate foreign questions and a direct domestic amount in 2010–11. |
| `derivation_inputs`, `_join_v_from_sample` | country.py lines 4725, 4978 | Leave the panel walk and sample attachment to Country. |
| `get_dataframe`, `to_parquet`, `format_id`, `get_formatting_functions` | local_tools.py lines 2418, 4554, 4797, 5551 | Reuse for literal sources, roster keys and wave builds. |
| `LogicalTableWave` | _logical_waves.py, Tanzania/_/data_scheme.yml lines 3–10 | Reuse the household_residence coverage pattern in the shared 2008-15 folder. |
| `_DEFAULT_MONETARY` and `convert` | currency.py and conversion.py line 172 | Cash and InKind are already registered. Combined needs country metadata and the coordinated shared declaration. |
| `finances.py` | Tanzania/2019-20 and 2020-21 | References the gate. Neither script registers sender-level receipts. |

## §3 Definitions

See STANDING.md §3 and `lsms_library/data_info.yml` under private_transfers.
Use Tanzania/_/CONTENTS.org #114 and #2425 for household identity. The R2
English form p. 43 and uniform panel questionnaire pp. 121–126 distinguish
a combined domestic amount and separate foreign gates. R4 pp. 44–45 and
manual pp. 81–83, SDD pp. 67–68 and Y5 pp. 52–53 describe later receipts.
Time is twelve months. Origin refers to the sender where recorded.

## §4 Invariants

See STANDING.md §4. Early household answers appear on several UPHI lines.
Require agreement on each projected answer, complete copies of the same
sender list, and exact coverage between Q1 and Q2. Use UPD including
Extended and Refresh, then SDD and Y5 including Booster. R1 has no module.
Keep missing clusters and absent amounts visible. Never add a split
component to a total or count a household gate as several households.

## §5 Reuse decision

A Tanzania helper is needed to reconcile the two files, validate copies
and route each of the three R2 questions. Use the existing response terms
and derivation API. Only plain No creates zeros, component by component
in R2 and jointly thereafter. Preserve TZS units before conversion.
Identify the NGO or religious category, retain ambiguous foreign codes
and exclude outgoing transfers and separately identified public programs.

## §6 Decisions

The maintainer approved all five rounds on 27 December 2026, including the
combined domestic value, institutional markers, five contradictions and
eight ambiguous codes. The shared Combined declaration is coordinated
separately. No open survey interpretation.

### Phase 3 — verification

- `Question`, `source_columns`, `_number`, `_aligned`, the three physical
  wave scripts and `TanzaniaTransferError` — OK (§§2–5). Reconcile Q1 and Q2
  on each UPHI copy. All 23,122 early household records and 24,756 detail
  rows agree on the projected fields, leaving 13,275 and 14,440 observations
  respectively. No missing sender line or gate mismatch.
- `_question`, `_answers` and `private_transfers` — OK (§§3–6). All 28,764
  answers match the source by household, wave, question and sender.
  Preserve all eight ambiguous origin codes and 15 institutional senders.
  All records join the sample including 60 rows without a cluster.
- `transfer_responses`, `inputs_gate_zero` and the derivation entry — OK
  (§§2–6). The raw-answer API replays 19,315 No answers with no payment
  or sender detail, corresponding to 15,409 cash zeros and 15,431 goods
  zeros. The five contradictions retain their amounts. The combined
  domestic question has no derived amount.
- `data_scheme.yml` and `test_gh2276_tanzania_transfers{,_live}.py` — OK
  (§§2–6). Cold subset, full, warm, trusted and Feature results agree.
  The paired build with the shared monetary definitions passed 463 tests.
  All 20,903 cash, 20,904 goods and 3,922 combined values agree with the
  FX and PPP-2017 factors across Country, Feature and standalone reads.
  Three answer rows use the nominal wave year fallback.
