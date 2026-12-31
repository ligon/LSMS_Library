# Prior-Art Ledger — #2782 Côte d’Ivoire 2021–22 input codes

**Search tier used** — ripgrep and git history on `479078593`. See also the
#1123 input identity, #2214 payments and #2336/#2426 provenance ledgers.

## §1 Task, restated

Identify the unreliable input and seed labels in the 2021–22 household
`plot_inputs` grid, including applied lines that never repeat a key. Reconcile
the complete grid, exclusions, losses, paid amounts and surviving labels on
both the Country and Feature paths. Preserve all prior answers, order and
payment choices. Establish whether the available evidence supports identifying
a crop for these lines.

## §2 Existing machinery

Paths under `lsms_library/`. CIV denotes `countries/CotedIvoire/`.

| Symbol | Source | Role | Tests | Decision |
|---|---|---|---|---|
| `household_ids`, `harmonize_input`, `harmonize_seed_crop` | CIV `2021-22/_/mapping.py:842`, `_/categorical_mapping.org` | Wave-specific IDs and mapped input and seed labels | `test_civ_2021_wave` | Reuse |
| 16B reader and check on repeated applied keys | CIV `2021-22/_/plot_inputs.py:73–119` | Loads both numeric codes and labels. Allows repeated keys only within the broad short-code group | `test_civ_2021_wave` | Extend before the use gate |
| `correct_s16b`, `stamp_s16b`, `derive_fertilizer_payment_at_sack_price` | `s16b_corrections.py:320,371`, CIV `_/cotedivoire.py:160` | Checks and applies prior reviewed corrections and stamps their provenance | `test_gh2214_*` | Reuse without edits |
| `most_complete_row`, `_audit_index_collapse`, `_normalize_dataframe_index` | `country.py:16275,14842,16372` | Select and audit one row per key | #323, #871, #2214 | Reuse without edits |
| `_harmonize_country_frame` | `feature.py:1121` | Canonical index and sentinels | Feature audit | Verify |
| `suspect_asset_ages` | `diagnostics.py:677` | Analogous check computed from returned data | Asset diagnostics | Insufficient after filtering |
| `supports`, `_flat`, `_evidence`, `build` | `crop_expenditures.py:237,283,509,1014`, `country.py:12436`, `feature.py:1262` | Only countries with valuation rules are providers. The present fitter has no 16B identity screen | #2395 | Screen the direct override without adding a provider |

## §3 Definitions and conventions in force

- `STANDING.md` §§3–4 and the grain contract in `CLAUDE.md`.
- CIV `_/data_scheme.yml:272–323`, `data_info.yml:277,398,4193` and
  `_/CONTENTS.org` under “2021-22 wired”, “plot_inputs” and #2214. The
  country grain is `(t, i, input, crop, u)`. Feature carries `crop` as `j`.
- CIV `_/CONTENTS.org:1598` says “those two columns mean different things”.
  The 2026-11-13 entry closes that WAITING item with “the two waves' columns
  now mean the same thing”. The current builders read purchases from 16B.08
  and 16B.09 and gifts from 16B.05 and 16B.07.
- CIV `_/CONTENTS.org:1307,1601–04,2535–46,2734ff` and #2463 record the
  acquired release, code loss and the chronology of the payment decisions.

## §4 Invariants and assumptions

- Use both `grappe` and `menage` within this wave. The E2 prefix prevents
  accidental links to the earlier survey. Sample supplies `v`.
- Identify the documented 24-line, two-code grid before selecting 16B.02
  uses. A blank, partial, novel or unkeyed grid has no classification. A full
  24-distinct grid clears this check alone. Keep the existing broader repeat
  assertion independent of this classification.
- Preserve the prepayment winner and file-order ties for each ordering.
  Keep payments only on the prior winners. Keep reviewed corrections, their
  derivation keys and the existing count of conflicting groups.
- A reported payment, grid position or matching marginal count cannot
  establish the lost identity. No input-specific or crop-specific pricing
  conclusion follows from an unflagged label alone. CIV lacks
  `_/crop_expenditures.yml` at this revision.

## §5 Reuse decision

| Quantity | Decision | Reason |
|---|---|---|
| Grid condition | New wave-local check with the existing 16B reads | The collision allow-list admits other short grids. The use gate and final collapse discard the evidence a returned-frame-only diagnostic needs |
| Quality signal | Carry a household-constant result to applied rows | Includes a household without any repeated applied key. This keeps the existing selection and payment sequence intact |
| Identifiers, reported and derived cells and counts | Reuse or leave unchanged | #2782 changes neither the code list nor the monetary treatment. The country has no live #2395 provider |

## §6 Open questions for the human

The maintainer's ruling (2026-12-31): add a nullable
`Input_code_compromised`, exclude bad labels from crop-specific fits, keep
reported payments and labels. A corrected producer assignment is still
unavailable. The World Bank catalogue lists v02. All 28 published
frequencies and the missing count match this archive, documented as v01.
The counts cannot recover the underlying identities.

### Phase 3 — verification

On the 2021–22 release, 38 two-code grids contribute 122 applied rows,
including 34 singletons. The previous selection keeps 66 affected rows
and 14,582 unaffected. Core drops 56 rows, including 55 in 31 groups with
conflicting records and one in a group of identical records. Across
these groups 51 distinct key-and-payload records disappear and five
drops remove repeated copies.
Every original quantity, label, payment, key and derivation on the served
return matched the independent reconstruction. The 9,077 retained payments
sum to CFA 600,158,765. The 39 retained payments on affected grids total
CFA 1,324,000. The 16 dropped payments total CFA 490,500. These counts
include the later reviewed changes in #2214.

The optional field is household-constant and is attached after payment
selection. Invented ties in either order retain their former winners.
An independent check compared every served cell on Country and Feature
to the 16B return reconstructed from the original grid and verified
cluster and household coverage. All 16 ordered row checksums for the
existing columns agree across both waves, both wave orders, single
requests and the all-wave returns. The archived 2018–19 control has
11,259 rows and CFA 490,070,965.

The separate #2395 screening change targets the direct build call with
explicit rules. Country and Feature have no Côte d'Ivoire valuation rules.
A synthetic control with one compromised buyer among three showed why
the label can neither supply nor receive a price. The purchase recipe
in `bench/research/crop_expenditures/fit.py` admits complete pairs.

Payment amounts, purchase units and use units stay available on the
excluded rows. How the exclusion is made is under "Pricing code after two
reviews" below.

The private control supplied explicit rules to the 2021–22 Feature return,
without adding a provider. All 9,096 purchase lines and CFA 600,158,765
survive. The 39 affected receipts retain CFA 1,324,000, and none is a
complete training pair. They contribute to 69 affected accounting rows
when differing purchase and use units are kept apart. No affected row
has a price or imputed value. All other rows of each view compare exactly
with a call on only the unaffected inputs. These checks establish the
exclusion and accounting. A market or model may impose additional
requirements on the remaining inputs.

### Pricing code after two reviews (2026-12-31)

The review of `0bbde8561` found five faults, all confirmed. A first
repair (`8cf684548`) checked every fitted answer for Côte d'Ivoire 2021-22
against the whole round. The review of that commit found the check tied to a
country name instead of the flag, and four times larger than needed for a
country that has no `crop_expenditures` rules. The scrum master chose the
plain version. `build` now reads the flag, whatever the country or round:

- `_purchase_lines`: a flagged purchase is not a `complete` pair, so it is
  no evidence. `_flat` also leaves it out of the implausible-purchase screen,
  as it does a household of `holdout=`.
- `household_table`: a flagged row gets no price, with the note
  `input code compromised`. One key with both verdicts is flagged.
- `_refuse_trained`, the check of `holdout=`, refuses a fit that used a
  household flagged in the table, or that has no reports to say.
- `_flat` reads a table with no `plot_id` as farm level, so the Country
  table keeps its uses.

Accepted limits:

- A fit made with flagged purchases is not caught when it is asked about a
  slice without those households, wrapped in the caller's own function, or
  labelled with another country's name.
- The check goes by household, not round: a fit of an earlier round that used
  a household flagged later is refused, and so is any fit without reports
  beside a flagged row.
- Rows whose flag is missing are priced like any other. That includes a table
  from which the column was dropped.
- Flagged uses still count in the reference cells of the implausible-quantity
  screens. This changes nothing in the real data.
- With `units='iu'`, a fitted size may still convert a flagged quantity.

`crop_valuation.py`, `harvest_kg_factors(price_implied=True)` and Metrology
food and sale fits read no `plot_inputs`. `seed_kg` and `nitrogen_kg` price
nothing and still count these rows by the served label.

Measured cold in private roots, base `cddb672b1` (#2837) against its merge
`3c003ff13`:

| What | Result |
|---|---|
| `plot_inputs`, every other cell: Country (each round, both, either order), Feature, Wave | equal |
| Cold, fresh-process warm, 2018-19 alone on an empty cache | equal, flag always `boolean` |
| Explicit empty rules, 2021-22, with crop sales | 42 uses under a lost label lose a value (CFA 1,828,931). 93 other seed uses are repriced (CFA 1,856,000 to 1,798,000). The round goes from CFA 1,118,553,075 to 1,116,666,144 |
| The same, 2018-19, and all recorded expenditure | unchanged |
| The same on the Country grain | 21,338 uses kept, 0 before |
| A Metrology fit on the 2021-22 purchases | made without the lost labels it serves the round and a slice; made with them (22 households) it is refused |
| `crop_expenditures` of Burkina Faso, Mali and Niger, both views | identical |
| Hashes | 23 of 640 country and 46 of 2,767 wave hashes move, all Côte d'Ivoire. No build fingerprint moves |
