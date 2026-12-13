# Prior-art ledger: GH #1696 Burkina Faso parcel inputs

2026-12-06. Parent `56e8900145720a389eef8c70876fe9d0ff349b58`
contains the independent Mali 2021-22 precedent. Search tier: git/rg, live
GitHub ruling history, and coordinator-supplied own-source card/count
receipts. Inherits [STANDING.md](STANDING.md), [Mali 2021-22 precedent](1696-mali-2021-parcel-inputs.md),
CLAUDE.md, and `lsms_library/data_info.yml`.

## Section 1. Task and authority

The [Dec 1](https://github.com/ligon/LSMS_Library/issues/1696#issuecomment-7329666192)
and [Dec 2](https://github.com/ligon/LSMS_Library/issues/1696#issuecomment-7356663675)
rulings add 2018-19 and held 2021-22 **Panel** s16a Q22/Q24, Q27/Q29
and Q30/Q31 to `plot_inputs` on own parcel keys. Tag the existing s16b
household rows `Farm-level` and never allocate, reconcile, or sum the grains.
No 2014 s16a, Cross_Section change, Panel data migration, default parcel-rate
route, or nitrogen policy change.

## Section 2. Existing machinery and reuse

- Burkina `_/burkina_faso.py:plot_features_for_wave` identifies a parcel
  as field/parcel Q02/Q03 formatted by `tools.format_id`. Its exact
  2018-19 wrapper calls `ehcvm_i`; the 2021-22 wrapper calls country
  `i` on the native two-element grappe/menage series. Reuse those native
  formatters before the existing framework ID walk; test keys against
  the actual plot-feature builder on common invented operands.
- The Burkina wave s16b builders are already separately tested for
  input identity, source role labels and acquisition amount/unit pairs
  (`tests/test_burkina_faso_plot_inputs_identity.py`,
  `tests/test_burkina_faso_1483_header_adapter_20261110.py`,
  `tests/test_gh1740_burkina_input_unit_labels.py`). Reuse those two
  emitted household frames before writing, without changing either
  s16b source role, amount gate, or raw code.
- Follow Mali `_ehcvm_parcel_inputs` and `ehcvm_plot_inputs_with_parcels`
  for reported-slot projection, incomplete/repeated-key refusal, nullable
  use answers, amount zeros, and unsummed concatenation. Its private
  projector depends on Mali's ID/label helpers and outputs a different
  key, so do not import it across countries. Put a Burkina-local
  projector in the existing hash-covered `_/burkina_faso.py`.
- Reuse the country's `harmonize_input` table for the three use labels
  and applicable input labels. Keep the 2018 local DAP fold and the
  Panel literal catch-all, not a new N rule. Reuse `ehcvm.served_unit_labels`
  and existing standard unit-to-kg parsing for explicit mass labels
  without changing any s16b unit spelling or `u_kg` table.
- Reuse the Burkina native-column provenance naming for a new optional
  string `s16aq23` on 2021-22 `Manure?` answer rows only. This is the
  principal mode of manure acquisition, not a purchase indicator,
  purchase/gift quantity or unit. No existing canonical plot_inputs
  carrier has that role. Known responses retain own card wording.

## Section 3. Source authority and local definitions

Receipt `rollout-own-cards-receipt.json` SHA-256
`8030942706d950f38f4583f3ee028cb6882f89421dc7faf73c719a0fefb7f7a8`
pins the two admitted cards. Held s16a pointer MD5s are
`6ad905fe91916f829d5332ffe7156db1` (2018) and
`a5cc1138d0d05c32f8acdaa386b0ce5a` (Panel). All three own use cards
decode actual 1/2 as Oui/Non. Q24, Q29a-d and Q31a-d each read their own
amount/unit pair. On Panel only, Q24a=9999 is unknown, even with a unit.
Do not blank any other field's code 9999 or convert a blank amount to 0.
Keep Q24b code 11 as a qualified unlabelled unit on measured Panel amounts.
The own Q24b cards name sack sizes but no weights. Panel Q29a2-d2
explicitly names 25/50/100 kg sacks; 2018 Q29a2-d2 names only generic
`Sac`. The 2018 and Panel Q24b menus differ at code 9. No exact own
workbook adding mass to Q24b was supplied. Do not borrow a Mali factor.
The two history anchors are `CONTENTS.org` “Parcel coordinates and key
layers” and “GH #1483: household input grain is not whole-instrument grain.”
The latter's then-unbuilt s16b statement was explicitly superseded by
the “Integration qualification” entry.

Count oracle `burkina-1696-held-ehcvm-source-slot-census/result.json`
SHA-256 `7dfc46fe71933729402d3940503720c84d3d104ea49ca35b8cf15cb684b6a768`:

| Wave | Source rows | Use answers | Measured amounts | Recorded zeros | Fully blank response rows |
|---|---:|---:|---:|---:|---:|
| 2018-19 | 12,441 | 37,301 | 39,041 | 22,236 | 7 |
| 2021-22 Panel | 8,467 | 22,048 | 27,566 | 17,132 | 1,117 |

One nonblank response row in each wave has a missing Q22, with other
use answers intact. Panel retains 545 affirmative Q22 without a
measured amount (487 blank plus 58 Q24a=9999). Code 11 survives on 129
measured Q24b slots (131 raw, two paired with unknown amounts).
All 2,027 nonblank Panel Q23 values, including 17 unlabelled code 6,
pair with explicit Q22 Yes per
`burkina-1696-panel-q23-link-proof/result.json` SHA-256
`c7555d883816289eb11c59a68e1e5a9353cc64004b4a2b0b40b34d9496ff3713`.
Retain them only on the actual answer row. Refuse any future Q23 value
not paired with an explicit Yes rather than fabricating a Q22 answer.
Replace 17 code-6 labels with `Unknown [Burkina_Faso 2021-22 s16aq23=6]`.

## Section 4. Invariants

Use `(t, i, plot_id, input, crop, u)` with the same `plot_id` as own
plot_features and `(not crop-specific)` on parcel rows. Household
`Farm-level` rows keep grain and all original payloads, with optional
`Applied` and `s16aq23` missing. The latter and raw household-only
integers may need nullable extension dtypes in the combined table.
Use-answer rows have `Applied` True/False, missing Quantity and
`u=Unknown`. Amount rows keep numeric zeros, independent units and
missing `Applied`. Missing units are `Unknown`; a unit alone is not
an amount observation. Preserve partial responses, reject content on
incomplete/repeated parcel keys, skip only content-free placeholders.
No case-based reinterpretation, cross-source borrowing, shared
transform/registry edits, or unrelated country change. Expect Burkina
hashes to change because its country module, scheme and Org table are
hashed inputs. Do not claim a measured corpus-wide cache impact yet.

## Section 5. Verification

Invented data only in this author pass. Run the two full wave wrappers
with injected readers/writers, exercise an exact prior household payload
subset, source-shaped Q22/Q23/24/Q27/29/Q30/31 edge cases, duplicate/orphan
refusal, native key equality with the actual plot-feature builder, and
existing nitrogen/unit transforms on Farm-level vs explicit-mass and
generic-sack parcel cases. Run the focused existing regression suites
and strict source-free API audit. Do not promote the source count receipt
into a claim that native/API/Make behavior has already been verified.

## Section 6. Open questions / limits

Source-backed native, Country/Feature, cache and protected backend checks
remain for an independent follow-up. A new own authenticated workbook
could establish additional Q24b mass, but no such evidence is supplied,
and exact historical household conversion changes must be measured
before any future unit change. The existing default parcel-rate
enhancement and #1276 acquisition are independent.

## Author verification against the ledger

- **OK (sections 2 and 4).** Both actual wave wrappers, with injected
  source-shaped frames, preserve the household acquisition payload when
  adding nonempty parcels. The tests compare actual plot-feature keys and
  enforce valid separate grains, unique inputs and no parcel acquisition
  from s16b. Raw household integers retain their values and width, with
  extension dtypes for structural NA on parcel rows.
- **OK (sections 3 and 4).** The synthetic Panel cases check code 11 and
  Q23 code 6, the independent Yes with missing amount, source-specific
  Q24b code 9, no borrowed masses and no guessed purchase. The existing
  mass transform handles the stated Panel Q29 weights. Synthetic household
  nitrogen is unchanged and generic sacks do not convert.
- **OK (section 5).** Exact import assertions, private roots,
  network namespace with loopback only, one build/numerical worker,
  and an unmocked survey-read refusal yielded 128 tests passing,
  two native tests deselected. Strict API audit passed. The first broader
  attempt is retained unchanged, including an unrelated Mali synthetic
  check that fell through to a Make/data attempt and failed on its
  unavailable isolated runtime. No real source was read or used to pass
  the final Burkina-focused checks.
