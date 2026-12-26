# Prior-art ledger for #2395, Malawi IHS2 plot inputs

Search tier used was ripgrep and Git. See STANDING.md for the shared baseline.

## §1 Task

Extend the registered Malawi plot_inputs table to 2004–05. The household
questionnaire reports use and payments at plot grain in the rainy plots
(section O) and dimba gardens (section R). Later rainy-season records are a
different instrument and must keep their existing values and grain.

## §2 Existing machinery

| Symbol | Source | Use |
|---|---|---|
| `_input_labels`, `_use_answer` | Malawi/_/malawi.py | Reuse preferred labels and three-state answers |
| `_seed_source_reference` | Malawi/_/malawi.py, #1298 | Bind input observations to the release before filtering |
| `is_use_answer_label` | transformations.py, #1118 | Exclude actual group-use answers from physical input totals |
| `_align_to_canonical_levels` | feature.py | Promote the season column and use the established missing-season label |
| `farm_participation.build_wave` | Malawi/2004-05/_/farm_participation.py | Follow case_id and the rainy and dimba names |
| `plot_inputs.py`, `Makefile` | Malawi/_/, ledger #1237 | Register the new wave and retain script dependencies |
| Independent Wave Leaves | Malawi/_/data_scheme.yml, ledger #1831 | Replace the completed absence with a proven independent wave |

## §3 Definitions

See data_info.yml at plot_inputs and its level sentinels, STANDING.md §3,
and Malawi CONTENTS at farm participation and plot input payments. O14 asks
for amounts of fertilizer applied, O15 for a single payment on the plot.
R16 records the latter only. The seed gate asks about use of purchased seed
or seedlings. It does not identify a crop, a purchase date or a quantity
bought. The payment questions include estimates of in-kind payments.

## §4 Invariants

STANDING.md §4 applies. Preserve amounts including zero and blank, the two
physical fertilizer slots, and the distinction between an amount applied
and one bought. Retain the existing Malawi index. Keep the two seasons
separate when constructing feature rows. The IHS2 boundary changes cluster
identity. Carry that warning through the existing framework.

## §5 Reuse decision

The type-code labels agree with harmonize_input, but O14 has its own unit
codes. Keep its local dictionary. Reuse the use-answer convention for
household answers on a plot, including an all-types payment row when a
single payment covers two types. Assign no price or nitrogen share to such
a row. Use the approved unknown crop for seed.

## §6 Decisions

The maintainer approved both seasons, one all-types payment, unknown seed
crop and amounts as recorded. The 2026-12-26 rulings keep and flag both
same-type applications on 139 plots, including 53 where all the recorded
details agree. Each O15 payment counts once. Keep explicit amounts beside
missing fertilizer types or negative and missing screens. O14e zero means
End of list. Each of its 2,721 occurrences has no second quantity, unit or
source. The O01 zero has no value label and is a separate case.

The earlier plan said “No farm table has this round today”. The #2211
entry instead says “2004-05 is served” for farm participation. Use its
household screen definitions, keep the unlabelled O01 zero distinct from
a blank and keep both distinct from an absent household. The old #2395
reference to 8,358 covers complete first applications with a payment.
The new entry in CONTENTS counts all 8,381 O15 answers.

### Phase 3 verification

Read the questionnaire pages 32 and 38 and the O, R and Filters releases.
The source-row check recovers 8,514 first and 5,688 second applications,
the three use answers on every plot that reported them and every payment,
including 1,926 zeros. The 17,473 positive payments lack a quantity bought.
There are 2,810 rainy payments on single applications and 5,571 on the
all-types question row, of which three have no application. No payment is
in both places.

An independent calculation from the two physical slots, the IHS2 unit
codes and the existing product shares recovers all 8,514 plot nitrogen
totals, 420,612.9175 kg. Two applied amounts have no type and receive no
share. The seed gate adds no physical seed. The payment-only lines add
no nitrogen. No area is available for an IHS2 fertilizer rate.

Cold, warm and assumed-fresh Country frames agree. Each of the five
later single-wave reads matches the pre-change frame exactly. In the
combined frame, IHS2 now supplies the first columns and introduces
season, Household_screen and Repeated_type. Aligning by column name
preserves the 368,509 earlier rows, data types and values. Feature
promotes season to the existing index level. Its dtype changes from
the fabricated constant's str to nullable string. The other waves
retain unknown_season everywhere. After accounting for that dtype the
common rows match exactly. Nitrogen, seed and fertilizer-rate totals
for later rounds are unchanged.

The Make target depends on sec_o, sec_r and Filters sidecars. The
operational digest applies to all three reviewed plot tables and to
the existing cluster_features empty receipt. The 2004-05 script
replaces one completed absence. The country compiler stays outside
the independent wave list. There is no country cluster_features
script or rule. The hash census changes 30 country and 180 wave
fingerprints, all Malawi. No transform or import fingerprint moves.
