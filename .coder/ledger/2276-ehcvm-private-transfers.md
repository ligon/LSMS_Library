# Prior-art ledger for #2276, EHCVM cash transfers received

Search tier used was ripgrep and Git at development 5d46293a5. See STANDING.md.

## §1 Task

Extend Uganda's private_transfers Country and Feature interface to 2018–19
and 2021–22 in Burkina Faso (both samples), Mali and Niger. Preserve the
household receipt question, each incoming cash transfer, the period that its
amount covers and the original categorical codes. Keep the evidence for
confirmed nonreceipt. No household total, annualization or net transfer.

## §2 Existing machinery

| Symbol | Source under lsms_library | Test under tests | Decision |
|---|---|---|---|
| private_transfers | data_info.yml:127,2132 and countries/Uganda/_/uganda_transfers.py:100 | test_gh2276_uganda_private_transfers.py | Extend shared schema, keep Uganda unchanged |
| _DEFAULT_MONETARY | currency.py:120 | test_gh2276_uganda_private_transfers.py | Reuse Cash and InKind |
| Wave.column_mapping, Wave.grab_data | country.py:2619,3127 | test_gh2209_planned_crop_sales.py | Use each arm's household formatter before any panel walk |
| Wave._input_hash, _collect_file_paths_from_block | country.py:2437 and local_tools.py:1210 | test_cache_hash_invalidation.py, test_gh2276_ehcvm_private_transfers.py | Declare both source files in each wave block |
| get_dataframe | local_tools.py:2418 | test_gh2030_stata_columns.py | Select only codes, household keys and money |
| Country.derivation_inputs, call_inputs | country.py:4725 and derivations.py:780 | test_derivations.py | Return evidence under raw household keys |
| Feature Vocabulary | data_info.yml:4385 | test_feature_vocabulary.py | Register the fourth country |

## §3 Definitions

See STANDING.md §3, CLAUDE.md, the private_transfers entries above and
AGENTS.md on derived values. The 2018–19 household questionnaire, sheet
S13a_Transferts (01–04 and 17a/b), and 2021–22 household questionnaires,
section 13 (01–09 and 22a/b), ask about money received over 12 months.
A regular amount has its stated frequency. The irregular amount covers
the 12 months. Sender relationship refers to the beneficiary. The country
codebook of the sender's residence determines the domestic category.

## §4 Invariants

STANDING.md §4 applies. Use the wave mappings, including Burkina Faso's
Cross_Section prefix, Mali's 2021–22 namespace and Niger's panel links.
See their CONTENTS.org and tests/test_gh1494_mali_2021_namespace.py and
tests/test_gh2425_niger_panel_unlink.py. The household grid is the base.
Entirely blank detail placeholders carry no transfer. Preserve numbered
lines with missing money, and every household without a listed transfer.
The 2021–22 screens route 02 and 04. Two computed No codes have no answers
at all. Keep those separate from a confirmed No and expose raw evidence.

## §5 Reuse decision

Use the YAML household reader with a wave mapping and a declared auxiliary
file as in planned_crop_sales. A new shared EHCVM helper is needed for the
one-to-many transfer list and routed receipt questions. Uganda asks about
cash or goods by origin on one line, so its two-component rule does not
apply. Keep the existing sample join, panel walk and currency registry.
Register only zero cash derived from a complete negative answer.

## §6 Decisions

The December 27 ruling permits both rounds and both Burkina Faso samples.
Keep all ten 9,999 amounts with a caveat. Keep the two missing Niger gates
and two all-unanswered computed No cases missing. A Yes alone provides no
amount. No open decision about these receipts.

## Phase 3 verification

The second search for s13aq17a, s13q22a, the numbered receipt fields,
private_transfers and SenderRelationCode found no other implementation of
this pairing. No Uganda logic, shared transform, script or Makefile changed.

- `_questions`, `_sources`, `_read`, `_gates`, `_details` and the six
  mapping hooks are OK under §§2–5. The seven receipt lists use explicit
  projections and the matching household formatter. Changing any one
  auxiliary sidecar in a private copy changed both cache hashes. Six
  injected missing or inconsistent inputs in the two-arm round all stopped
  the Country read before it could write either cache.
- `derive_gate_zero`, `inputs_gate_zero` and the three registries are OK
  under §§3–6. All 42,804 household answers rejoin under the served keys.
  Each of the 27,375 selected rows carries a cash-only derivation tag.
  Four unanswered cases remain blank. Two have zero flags in the release.
- `private_transfers`, the three schemes and the shared Feature vocabulary
  and columns are OK under §§1–5. The 50,877 pooled observations reconcile
  to every sample and all 22,941 numbered lines. Exactly 557 Yes households
  lack a list. Six additional amounts on numbered lines are missing.
  The ten ambiguous amounts retain their frequencies. The country notes
  and user guide explain these readings.
- `tests/test_gh2276_ehcvm_private_transfers.py` covers these decisions,
  including independent native keys and amounts, warm and subset reads,
  currency and pooled provenance. All 39 tests passed. The offline set
  including Uganda's earlier reader, panel keys, vocabulary, derivations
  and planned crop sales passed 221 tests.
