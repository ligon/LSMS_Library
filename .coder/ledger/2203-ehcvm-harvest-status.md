# Prior-art ledger for #2203, harvest status at the crop line

**Search tier used** — ripgrep and git, including #2260, #1437, #1360 and #2015.

## §1 Task, restated

Expose the original section 16C harvest-completion code and label on
`crop_production` for Burkina Faso 2018–19 and Niger 2018–19 and 2021–22.
Keep records without quantities. Flag the eight positive Niger harvests
accompanied by an explicit no-harvest label. Preserve the reported quantities.

## §2 Existing machinery

| Symbol or path | Role | Checks |
| --- | --- | --- |
| `lsms_library/ehcvm.py::stamp_harvest_to_date` | Keys a recorded quantity on a line answered Non | `test_gh2203_ehcvm_harvest_to_date.py` |
| `Burkina_Faso/2018-19/_/crop_production.py` | Local tail, source labels, plate quantities | #824 and #2203 |
| `Niger/{2018-19,2021-22}/_/crop_production.py` | Stable filtered positions in 2018 and `production_obs` in 2021 | #1360 and #2203 |
| `crop_valuation.py::gross_output_check` | Uses the separate disposition-level completion measure | #2015 |
| `private_transfers` response states | Qualify contradictory answers without replacing amounts | #2276 |

## §3 Definitions and conventions in force

See `STANDING.md` §§3–4, `lsms_library/data_info.yml` under `crop_production`,
both countries' `_/CONTENTS.org` sections for #2203 and #1437 and the
maintainer decision of 27 December 2026. In 2018–19 the gate is `s16cq10`.
`s16cq11` is the share still to harvest then, and the gate in 2021–22.

## §4 Invariants and assumptions

Keep the label and code synchronized with the line, including repeated
household crops. Keep all three fields absent on additional sale-only lines
and on other waves. An unlabelled 3 in 2018–19 carries no inferred meaning.
The 2021–22 label Récolte nulle and a positive quantity are inconsistent.
Their flag records a disagreement between two answers. It changes neither
answer nor any derivation, price, disposition or harvest total.

## §5 Reuse decision

Reuse the two existing reads for labels and codes and the exact filtered
position and source-token alignments used for the harvest-to-date marker.
Keep `stamp_harvest_to_date` unchanged for its other callers. Share only the
line-level validation and presentation among the three approved scripts.
Native gate status and household-crop summary answer different questions.

## §6 Open questions

No authority to interpret code 3 in 2018–19 or choose which of the eight
contradictory answers is correct. Both matters remain explicit.

### Phase 3 — verification

The original columns, types, order and index agreed on cold and warm
Country reads of 56,580 Burkina Faso and 49,042 Niger rows, and on the
105,622 pooled rows. There are 42,237 status codes, 392 without labels,
and eight conflicts. Applied the existing #2425 ID mapping once when
matching the 2021–22 source to the served households. All 12,933 original
positions agree on code, label, plot, quantity and flag. The focused
suite passed 145 checks including the retained-leaf and pin checks.
Nine Niger observations tests require an authentication check outside
the local pytest configuration. Their assertions also passed when
replayed directly on the four-wave build in the combined rehearsal
with the other proposed changes. Both relative Burkina Faso Make targets resolve to the wave
script in its own directory. The 2018–19 source is still 16C alone.
The 2021–22 leaves still read panel 16C and 16D. All three source
sidecars, the operational Make digest and the 2021–22 script are
unchanged. Only the reviewed 2018–19 producer pin moved.

The two country registries move 56 country and 83 wave hashes in those
countries. No other country, build transform or framework hash moved.
