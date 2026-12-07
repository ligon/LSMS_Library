# Malawi #1288 and #1275: historical plot-input source declaration

Read-only investigation and exact donor `8cc9ce0211189cb4311eeaf01409596a605fd4ad`.
Git/ripgrep search tier; inherit `STANDING.md`, `1275-malawi-plot-inputs.md`
and the landed #1174/#1190 rules.

## §1 Task

Make the already-read 2016-17 Cross_Sectional Module D dependency visible
to both the wave hash and the public strict all-wave Make transaction.
Keep the old restricted-column native read and historical output.
Do not change Module D roles, unit semantics, source or eligibility.

## §2 Machinery

- `Malawi/_/malawi.py::read_module_d_columns`, already used by
  `Malawi/2016-17/_/crop_production.py:89`, does a restricted read through
  declared L1 or the same countries-root-relative DVCFS key. Covered by
  `test_gh1228_malawi_cowpea_label.py` and 12 generated actual ReadStat
  parity cases in the RED packet below.
- `local_tools.scan_script_data_refs`, `Wave._input_hash` and
  `Country._make_declared_inputs` discover actual driver-relative
  literals. `Country._make_build_root` copies exact held inputs into the
  private transaction and verifies promotion.
- `test_malawi_plot_inputs_cached_reader.py` and
  `test_1111_malawi_applied_kg.py` exercise the closed literal bytes,
  native-format read, frame amounts, L1 preference and cleanup.
  `test_gh1190_selected_farm_carrier.py` compares actual historical driver
  assembly and write controls against the pinned pre-carrier fixture.

## §3 & §4 Definitions and invariants

The historical Latin-1 exception is recorded in Malawi `CONTENTS.org`
under Plot Features and the source-only restricted-reader entry.
Do not invoke the full decoder or broaden the exact `_D_USECOLS`.
The D38, native b/c versus enumerator total, Question 20 label and
old H decisions are not being revisited. Neither `plot_features` nor
`plot_labor` changes. Only private exact local L1 roles are admitted.
Seven older Sample covers begin to matter only after strict Make prepares
and produces the table.

## §5 Reuse decision and evidence

Use the existing sibling restricted reader and anchor its literal path
at this driver. The shared helper's metadata pass makes the same
pyreadstat 1.3.6 projection as the former direct restricted call for
present, missing and empty requested names. It leaves errors and cleanup
intact in local cases. No additional decoder or normalization layer.

Read-only RED packet `malawi-1275-strict-make.cRDzqdWl` has manifest
digest `97e54c6a77b879e35653a63fc019a77e0e0a0ba15a34e08c5255ab84549164f2`.
It binds 26 exact held D/G/H and modern covers (244,798,280 B). The
stock country compiler's 2010-11 and 2013-14 private outputs have
56,780 and 20,211 prefinal rows. The actual 2016-17 strict compiler
then refuses because only this D operand is missing from the private
copy set despite its genuine object being locally held and verified.
The Wave source hash also previously rebased the same literal to a
phantom. There is no all-wave output to borrow, re-stamp or warm.

## §6 Open questions

None about binding or scientific policy. The actual cold and warm
strict all-wave run verifies value-preserving compilation and finalizer
scope on exactly the 26 existing plot inputs plus seven sanctioned
older Sample covers. Other path normalization problems are out of scope.

Sue
