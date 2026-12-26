# Prior-art ledger for #2457, Malawi plot input units

Search tier used was ripgrep and Git. The standing baseline in
`STANDING.md` applies throughout.

## §1 Task

Read the units written beside Malawi’s other-unit codes on plot inputs,
including household acquisitions. Keep the native counts. Give each
recoverable unit its own label and a route back to the recorded answer.

## §2 Existing machinery

| Symbol | Source | Use |
|---|---|---|
| `_clean_freetext_unit`, `_specify_text`, `_metric_kg_factor` | Malawi/_/malawi.py, #2474 | Normalize written units and check explicit masses |
| `read_module_d_columns` | Malawi/_/malawi.py | Read a restricted set of columns in the affected release |
| `_seed_source_reference`, `_seed_block`, `_seed_acquisition_block`, `_input_purchase_block` | Malawi/_/malawi.py | Preserve source-line identity and distinguish planting from buying or receiving |
| `_agree_purchase_units`, `_append_input_purchases`, `assemble_plot_inputs` | Malawi/_/malawi.py | Keep the existing rules for assigning units and correcting payments |
| `_parse_explicit_metric`, `seed_kg`, `nitrogen_kg`, `fertilizer_rate` | transformations.py | Check the weights implied by the served labels |
| `2457-malawi-2019-other-unit.md`, `sweep-malawi-input-payments-20261224.md` | .coder/ledger | Preserve earlier decisions on unsupported units and payments |

## §3 Definitions

See the Malawi CONTENTS notes on household purchases and the separate
acquisition components, the plot_inputs entry in data_info.yml and
STANDING.md §3. A planted amount and a purchase can have different units.
The input observation identifies the original line even if two descriptions
now give the same unit.

## §4 Invariants

STANDING.md §4 applies. A listed code wins. Reading a unit must not create
an acquisition, duplicate a panel row in 2024–25, change a quantity, transfer
a payment between observations or supply a weight for a solid measured by
volume. Keep the original order of the source lines through any filtering.

## §5 Reuse decision

Use the Malawi food reader for unambiguous masses and the harvest list for
seed names. The additional decisions cover ambiguous descriptions, including
vehicles, multiple quantities and individually reviewed exceptions. A
generic metric parser alone cannot adjudicate them. Keep the exceptions
specific to the source observations in the decision.

## §6 Decisions

The maintainer approved reading stated masses and keeping ambiguous units
unweighted. Of 57 manure lines written in single tonnes, 47 retain 189 tonnes.
The ten exclusions total 275 tonnes. A further excluded line gives a
different multiple of a tonne. The comparison with area describes the
review of these records and creates no general area threshold. The separate
2004–05 extension is outside this task.

### Phase 3 verification

The first count of harvest-list answers was 747. It included nine answers
outside the two seed modules and six repeated panel lines. The leading-one
reader admits three more. This leaves 735 named seed units and 734 served
lines. One line has only a name after decoding the planted amount as
missing (#2161 and #1174). The original code remains in derivation_inputs.

Across 28 files, all 14,765 eligible answers matched the independent
selection, including the two F07 text fields in the 2016–17 cross-section
and 11 answers with leading or trailing spaces. The same input replay
checks all eleven manure exclusions and the three separate repeated-number
exceptions. The seed-unit check in #1190 now traces the five purchases
whose three written units never occur on a use row to the source answers.
The purchase-code test and the exact inverse check of the original
assembly remain in place.

Comparing all 368,509 rows of Country and Feature in the same order gave
2,881 changed rows in 2,040 households. Differences were confined to
unit labels and Derivation. The cold and warm frames agree. Ten rows
retain an earlier derivation key. Replacing the two unit columns with
their previous labels restores all purchase and use audit flags. The
five changed purchase flags and six changed use flags concern the seed
comparisons that condition on the unit.

The 17 household fertilizer purchases with newly readable masses retain
K491,250. The 124 newly labelled seed acquisitions with payments retain
K1,172,280. Thirty of these have a mass and positive quantity. Prices
computed per kilogram are finite wherever a newly identified mass and a
nonzero quantity permit that comparison. Reported values, including zeros
and all #2476 exceptions, remain unchanged.

The additional 27,495.407 kg in seed_kg reconcile by plot with and
without volume equivalence. Nitrogen, fertilizer rates, crop_production,
plot_features, cluster_features and sample agree exactly. All 24 Make
probes and 14 independently rebuilt wave outputs were checked. The same
Make digest applies. Four plot_inputs scripts change and the other ten
enrolled outputs are identical.

The tests rejected 18 deliberate faults in the source selection, label
reader, quantity checks, household and source binding, preservation of
payments and earlier provenance, attachment to the planted line and
exclusion of an empty line.

Independent review located two otherwise missed seed units. A leading
one is part of a mass when followed by a metric and a container. It
still falls away before a named unit or a second, explicit mass. The
two additional one-kilogram units enter the totals above. Six added
synthetic examples failed before this distinction. A separate duplicate
record control checks that the 2010–11 D positions used for the exceptions
refer to the file before duplicate removal, as for G, H and F.
