# Prior-Art Ledger: crop_disposition valuation checks (issues 2263, 2289; PR #2314 review)

> Branch `sweep/crop-valuation-checks-20261223`, from `86d0af9ab` (the approved head of
> PR #2314).  Inherits `sweep-crop-disposition-value-20261222.md`,
> `sweep-crop-disposition-followup-20261223.md` and `STANDING.md`.

**Search tier used:** ripgrep+git floor (GitNexus unavailable on Savio; CLAUDE.md "Code
intelligence").

## §1 Task, restated

- **#2263 (rewritten body).** Report a sale whose unit is the kilogram and whose `Quantity`
  and `Quantity_kg` disagree; give the ratio to the unit's stated mass, where the mass comes
  from, and how many other sellers there are.  No served value changes.
- **#2289.** `crop_disposition(valuation='sale_price', holdout=...)`: the named households'
  sales price nothing, from either sale source; counted by source and wave.
- **PR #2314 review.** N3: the donor warning covers a wave whose keyed rows cannot donate.
  N4: tests that kill the review's mutants.  N2: one sentence.  N1: nothing.
- **#2298** (Ethiopia's partial gross-output check): not ruled, not built (§6).

## §2 Existing machinery

| symbol | path | what it does | reuse / extend / new |
|---|---|---|---|
| `holdout=` | `metrology/_fit_sales.py`, `_fit_food.py` (#2288) | a flagged report withholds its whole household; ids counted, never printed | the rule (whole household, every wave); the argument differs, §6 |
| `_extra_sale_donors`, `value_disposition` | `crop_valuation.py` | donors and ladder | extend |
| `gross_output_check`, `sold_kg_factors` | `crop_valuation.py`, `transformations.py` | report functions on a served frame, summary in `attrs` | the shape of `sale_kg_check` |
| `quantity_audit._stated_masses`, `_usable_units` | `quantity_audit.py` | a label's mass; a unit that names one | reuse |
| `quantity_audit._sale_price_reference`, `harvest_kg_factors` | | | not touched: Ethiopia's hashes fold them |

## §3 Definitions in force

- Ethiopia's section 12 sales (W1-W3: tree and root crops, held by `crop_production` on the
  section 9 row or a Farm-level row, found only by the key `sect12-sale-period`) are donors and
  never rows of `crop_disposition`.  This is the idiosyncrasy that decides #2289: no filter on
  the served table can withhold them.
- Mali's and Burkina Faso's `s16dq05c` (`sold-kg-estimate`) is the respondent's TOTAL for the
  sale, a second report.  Burkina Faso's `emc-plate-kg` (4 rows) is the library's rate times
  `Quantity`: it can check nothing.
- A donor's Site Q verdict: "a flagged sale never donates" (`AGENTS.md`, approved wording).

## §4 Invariants held

- No `holdout=`: frame, record and warnings as before.  `sale_kg_check` writes to nothing.
- A warning or refusal prints counts, never a household id.
- N3 is judged before the holdout: withholding every section 12 seller is the caller's choice.

## §5 Decisions taken

1. **Household ids, not a boolean Series.**  Metrology's `holdout=` is aligned to the frame the
   caller passes.  Here the library reads the donors itself, and a household with section 12
   sales may have no row in the disposition frame.
2. **`Feature` takes `{country: ids}` only.**  Ids repeat across countries.
3. **Site Q judges the remaining sales without the withheld ones.**  Otherwise a withheld
   sale's own quantity could flip the verdict on another sale and so reach the prediction it is
   meant to be tested against.
4. **`sale_kg_check` is a function, not a column or a warning on the table.**  Site Q's row in
   `AGENTS.md` stays true, and no threshold is chosen here.
5. **One vote per seller, own household out, no minimum.**  The number of sellers is a column.

## §6 Open

- #2298, three questions: what "not known unfinished" covers; W1 shares or no check; W2/W3
  labelled separately or excluded.

- The pointer in Ethiopia's `CONTENTS.org` to PR #2313's counts (W5 coverage with the table):
  #2313 was open when this branch was finished.

## §7 Measurements (cold roots at `409f99279` against `86d0af9ab`, n0022, 2026-12-23)

- Default, valued, valuation inputs, one-wave, `Feature` and `crop_production` frames of Mali,
  Burkina Faso and Ethiopia: 18 of 18 equal, with `attrs` and warnings.
- Hash probe: 0 of 575 tables, 0 of 2,411 wave tables, 0 of 48 build fingerprints, 0 of 38
  framework fingerprints.  A no-op statement in `harvest_kg_factors` moves 26 / 130 / 0 / 1,
  all Ethiopia's.
- #2263's counts on kilogram sales reproduce: Burkina Faso 242 (5 above ten-fold, 2 below, 230
  within two), Mali 495 (all equal).
- Site Q verdicts on the sales that remain, 20 random tenths withheld per country: Mali and
  Burkina Faso no change; Ethiopia's own sales one newly flagged, none unflagged; its 7,142
  section 12 sales no change.
- The section 12 donor warning fires on no wave.

