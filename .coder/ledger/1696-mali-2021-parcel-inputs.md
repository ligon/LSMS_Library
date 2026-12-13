# Prior-art ledger: GH #1696 Mali 2021-22 parcel inputs

2026-12-06. Source-free lane on local rehearsal parent
`caa038b95cb77d4c2f017c4fc3cbc58f789b54ba`, not hosted development.
Search tier: rg and pinned git, prior live GH #1696 history, and coordinator
receipts for own release cards, questionnaires and aggregate counts.
Inherits [standing baseline](STANDING.md) sections 2-5,
`CLAUDE.md`, `lsms_library/data_info.yml`, and
[2018-19](1696-mali-s16a-manure-pesticide-reconstruction.md),
[namespaces](1494-mali-2021-namespace.md), and
[DAP](1696-dap-catchall-derivation.md) ledgers.

## Section 1. Task and authority

The [Dec 1](https://github.com/ligon/LSMS_Library/issues/1696#issuecomment-7329666192)
and [Dec 2](https://github.com/ligon/LSMS_Library/issues/1696#issuecomment-7356663675)
rulings authorize Mali 2021-22 s16a Q22/Q24, Q27/Q29 and Q30/Q31 in
`plot_inputs` on own parcel keys, beside the unchanged s16b household
`Farm-level` rows. Do not allocate, reconcile or sum the grains. Dec 2's
"as Mali does" wording for Burkina/Niger optional `Applied` conflicts
with the Mali scheme's explicit required `Applied: bool`; keep the
actual Mali declaration and existing per-type s16b use=Oui behavior.
Leave Q23 acquisition mode, refuse, application count, later countries
and the separate default parcel-rate problem untouched.

## Section 2. Existing machinery and reuse

- `Mali/_/mali.py:_ehcvm_parcel_inputs` checks positive whole input
  keys, rejects incomplete content keys and repeats, and emits nullable
  answer/amount slots before checked two-grain concatenation by
  `ehcvm_plot_inputs_with_parcels`. Reuse without changing shared code.
  Covered by `test_gh1696_mali_s16a_{parcel_inputs,manure_phytosanitary}.py`.
- Reuse `_EHCVM_INORGANIC_SLOTS`, `_input_labels`, `harmonize_input`,
  the two existing question-row labels and existing `Manure?` label.
  Add own release preprocessing in the existing 2021-22 wave script.
  Do not make a shared categorical or schema edit merely to annotate
  this release.
- `ehcvm_household_ids(..., wave='2021-22')` uses `ehcvm21_i`;
  `2021-22/_/plot_features.py` already uses the same Q02/Q03 land key.
  `CONTENTS.org:3653` records all raw households get `EHCVM21_`,
  even where printed numbers repeat across waves. Neither writer
  applies the canonical map; only existing approved links are walked
  by the framework. Do not copy the 2018 bare-ID convention or add
  `v` to the producer.
- Keep `s16b_plot_inputs_for_wave` and its naive numeric inputs in
  the existing order; own gift, purchase and use fields and units are
  distinct. Covered by `test_mali_1483_header_adapter_20261110.py`.
  Retain the literal DAP label and existing recorded 0.18 assumption.

## Section 3. Own cards, missingness and checks

Receipts `mali-2021-exact-q24-forms-receipt.json`
SHA-256 `eaeae5c8d42dcb0ff12aa376b487841a10c80ea7a7d99e85d071395457d04e27`
and `rollout-own-cards-receipt.json`
SHA-256 `8030942706d950f38f4583f3ee028cb6882f89421dc7faf73c719a0fefb7f7a8`.
Both exact v01 forms (catalog 6275, downloads 100365 and 100366, PDF
pp. 76-77 and 85) agree. The actual three answer cards label 1/2
as "1. Oui"/"2. Non". Read s16a numerically, then explicitly decode
each answer and own unit code. Q24a has a partial value card: exactly
98 is unknown manure quantity; no Q24 amount or unit-only row is
served on those keys. Keep the independent Yes, including the one 98
with a Q24b unit. Q24b's three named sacks and Q29's generic Sac state
no mass. Do not transfer the 2018 sack factors or Burkina's 9999 rule.
The four independently verified Q31 unit cards happen to agree,
but a slot may use only its own unit value.

## Section 4. Invariants and fingerprint boundary

One record per `(t,i,plot_id,input,crop)`; type rows keep recorded
zero, missing unit on a numeric amount is `Unknown`, answer rows
have Boolean `Applied` and no quantity. Parcel purchase, gift,
improved and input-identity carrier fields remain missing.
No EAC-I reduction, implicit flag/amount dependency, cross-wave
card fall-through, generic sack mass, or cross-grain allocation.
The build emitter is a 2021-22 wave-local file; metadata-only hash
comparison will quantify the conservative wave-module hash and the
all-waves composition at country L2. Shared country files and older
wave production code need not change.

## Section 5. Verification charter

Expected marginals are in `mali-2021-source-free-count-oracle.json`,
SHA-256 `1cd37387d13a3fe13c33816c75a4ddebd7ac20f7df24c5d6fd8d17057ceded22`.
They imply 6,638 complete parcel keys, 19,914 answer rows, 22,881
numeric amount rows after excluding 304 unknown Q24a cells, and 13,125
recorded zero amounts. The other 3,286 wide rows are placeholders.
Native counts are previous receipts, not results of this branch.
Test invented field/ordinal keys, answer/unit code validation,
orphan and bad identities, 98/9999/zero behavior, exact measured-vs-
unknown profiles, wave runner schema and native household-input
parity against its existing helper, and frozen 2018-19 controls.

- **OK (sections 2-5)**. The mounted Savio Python, exact checkout,
  one build and numerical worker, private roots and disabled networking
  ran 226 targeted tests (4 marked cases deselected). The invented
  9,924-row grid checks the full 42,795 ordered parcel keys and the
  stated answer, amount and zero counts. Actual driver source routes
  are exercised with invented inputs, covering exact prior household
  frames, DAP treatment, the real plot-features key assembler, approved
  ID-walk behavior, and earlier-wave parity regressions. The
  source-free `make api-audit` also passes.
- **OK (section 4)**. Compared all declared hashes across parent and
  candidate without reading survey payloads. Mali 2021-22 changes
  15/15 wave hashes, while Mali's 2014-15, 2017-18 and 2018-19 hashes
  stay equal (0/16, 0/13 and 0/16 changes). All 24 Mali country hashes
  compose the changed wave and therefore move. All 8 Burkina and 10
  Niger wave/country controls on `plot_inputs` and `sample` stay
  equal. This does not measure cache rebuild times or native results.

## Section 6. Residuals

This lane has no native input authorization. An independent verifier
must separately authenticate the staged two inputs, compare exact
typed keys, payloads and units to the native release, and replay
bounded Wave/Make cold and warm. Public Country/Feature use the actual
Sample join and need a separate exact dependency grant. No native
household conversion, plot-feature dependency, or later release claim
follows from the synthetic verification.
