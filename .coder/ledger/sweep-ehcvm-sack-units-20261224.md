# EHCVM use and purchase units in section 16B (GH #2214)

## §1 Scope

Implement the 24 December 2026 decisions on questions 35 and 41. Identify each
inference on the exact household input line. Preserve all source rows and
make the use and purchase evidence separately retrievable.

## §2 Existing machinery

The 13 wave scripts read section 16B before mapping its input, crop and two
unit questions. The Senegal and Burkina Faso 2021–22 adapters also carry raw
numeric fields. The Mali and Burkina Faso builders combine household reports
with parcel reports from 16A. Run the corrections before mapping, then
verify and mark the household row after the adapter has run. Leave the
existing duplicate, missing-code, parcel and manure checks intact.

Use `derivations.union_keys` for overlapping operations, `derivations.yml`
for the evidence and `Country.derivation_inputs` for original answers.
The earlier Côte d’Ivoire payment rules from #2463 affect a different
set of records. The current pricing code in `crop_expenditures.py`
requires an explicit classification for each input key.

## §3 Definitions and decisions

Use the existing indexes in `lsms_library/data_info.yml` and country
modules, as described in `STANDING.md`. The identity within the source is
`(grappe, menage, s16bq01)` on records with `s16bq02 = 1`. Keep the two
unit cards distinct. The purchase payment is question 09c. Use is 03a
and 03b, purchase is 09a and 09b, and 07 records gifts.

| Interpretation | Uses | Purchases | Evidence for the reviewed set |
|---|---:|---:|---|
| Count 50 kg sacks | 162 | 242 | 235 nominal kilogram purchases cost at least 20 times the input and wave median, and seven recorded tonnes have a second source supporting the sack count. 143 uses repeat a sack purchase and 19 more agree with sack counts on the plots. |
| Replace the amount from plots | 10 | 0 | Every positive 16A amount for this input is a sack count. The sum matches the number bought. |
| Interpret the number as kilograms | 22 | 26 | 21 very large reported applications in tonnes, one Senegal entry in grams and 26 purchases at kilogram prices with supporting evidence. |
| Interpret the number as litres | 70 | 104 | Pesticides, herbicides, fungicides and other crop protection products. The opposite side reports the same number of litres. |
| Divide payment by 100 | 0 | 1 | A Côte d’Ivoire animal-waste payment implies an implausible price. The factor is an inference. |
| Exclude price from other households | 0 | 2 | DAP and urea purchases in Mali. Keep the filed quantities and payments. |

The thresholds describe the review. They do not automatically change a
new record. Each operation applies to a set of one-based record positions
in `lsms_library/_s16b_decisions.py`. A per-file checksum covers the
instructions, household and product keys, application gate, use,
purchase gate, purchase and payment. Check it against the decoded read.
The input audit returns the original cells, including numerical missing
codes. The checks use only data obtained by the caller through the
established data access path.

## §4 Invariants and assumptions

- The 639 operations occupy 474 rows. Multiple operations on a line must
  concern opposite sides. A changed source or a missing, repeated or
  misidentified line calls for review.
- The 50 kg size is a modelling assumption. Plot counts corroborate the
  quantity bought on 208 of the 235 initial purchases. For one Senegal
  2021–22 NPK use, 100 kg sacks remain plausible. That choice would
  double the assigned quantity. The broader question of Senegal's
  `Sac Gros` unit stays open in #2485.
- A use correction has no bearing on the recorded payment. A unit change
  uses the household's own evidence. The estimated payment and the two
  unsupported Mali prices cannot set a price for other households.
- Prices, missingness, grade and purchase flags use the existing rules in
  `.coder/ledger/2395-crop-expenditures.md`. Keep a distinction between
  revising a household's implied unit price and revising its spending.

## §5 Reuse decision

A single interpreter checks source positions against their evidence.
Wave scripts still own their mappings and write their usual files.
No new raw files, public lists of household responses or cache format
changes are needed. As in #1696, the served 16B household amount and the
16A parcel amounts belong to distinct levels. Compare their totals
separately.

## §6 Remaining uncertainty

Treat the changes as reviewed inferences. Neither close #2485 nor apply a
general rule to other releases. A new observation requires a new review.

### Verification

Fresh reads across all seven countries retained every line. The only
differences in `plot_inputs` were the 474 marked records. Original transport
fields agreed. The same warning categories appeared, covering five fewer
high values. High uses fell from seven to five in Benin 2021–22, seven to six
in Côte d’Ivoire 2018–19 and three to two in Mali 2018–19. High purchased
quantities fell from 13 to 12 in Côte d’Ivoire 2021–22.

For the ten plot totals, the original 16A fields retain all 24 plot records,
including the 14 positive reports for the relevant fertilizer. Each positive
report carries code 3, labelled either “Sac” or “3. Sac”. Each 16B gift
question records No. Check those answers and reject other labels, including
a conflicting sack size. Direct use multiplications rely on 16B alone.
The purchase and use keys and the 17 older Côte d’Ivoire adjustments
were checked separately.

The initial comparison counted only mass units in ten rounds of Benin,
Burkina Faso, Côte d’Ivoire, Mali and Togo. It reproduces 6,983,218.35 kg N
with `nitrogen_kg(volume_as_mass=False)`. Including liquid fertilizer adds
7,965.81 kg. Across all 13 rounds the default household-level total goes
from 7,075,872.15 to 2,963,470.38 kg N. The 21 tonne entries alone account
for a reduction of 4,091,953.95 kg N. Four additional household totals become
measurable, including a zero for phosphate. The changes match the sum
of the affected input lines for each household.

The purchased amounts paid in Mali and Burkina Faso agree for every
household and round. Repeating four five-way splits using
`bench/research/crop_expenditures/hidden.py` gives the results in
`docs/guide/crop-expenditures.md`. Price accuracy on the corrected
data measures consistency. It cannot establish the true sack size.
