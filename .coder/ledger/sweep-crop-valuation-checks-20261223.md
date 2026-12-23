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
- No warning or refusal of `holdout=` prints a household id, nor a mapping key it does not
  recognise.  Site Q's read-time warning and `DonorOverlapError` still name households, by design.
- Every country a mapping names is one the call reads, or the call is refused.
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
6. **An unrecognised mapping key is never printed (PR review, B1).**  A near miss names the
   library's own country instead, and only for a key with no digit.
7. **`Country(X)` refuses a mapping that also names others (B2).**  One rule for both doors:
   a named country the call does not read withholds nothing.  A caller with a mapping for
   several countries passes `holdout={X: mapping[X]}`.
8. **A partial mismatch warns, with counts.**  A sample drawn from the whole survey will warn
   for its households without crops; the message gives that reason first.
9. **An unclassified weight key is not compared** by `sale_kg_check`.

## §6 Open

- #2298: ruled 2026-12-23, on its own branch `sweep/ethiopia-gross-output-20261223`.

- Done after the merge of development `aa96ade8b`: Ethiopia's `CONTENTS.org` with-table counts
  now include PR #2313's units (§7).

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
- Mutants (step `cvc-mut`, K8 in the final step): 31 of 31 fail a test.  The review's N4 list:
  donor quantity from the harvest = N4a; donor state dropped = N4b; `_held` widened to `OSError`
  = N4c; the `test_gh2264` clause widened to `Exception` = N4d, now one shared helper
  (`tests/served_data.py`).  With `lsms_library/` at the base, 34 tests fail.
- A withheld sale gets no Site Q verdict.  Its own row does not use one: an unvalued sale is
  `sale_value_missing` before any flag is read.  The read-time Site Q warning still names
  offenders on the whole frame, so it can differ from a holdout call's donor exclusions.

### After merging development `aa96ade8b` (#2313 and #2314 merged), step `cvc-fm`

- Development against the merged head: 0 of 575 / 2,411 / 48 / 38 hashes move.  18 of 18 frames
  and their `attrs` are equal.  One data root, so development was read cold and the head warm;
  the only warnings that differ are cold-build ones (22 file-decoding, one cache miss).
- The holdout and sale-kilogram counts above are unchanged.
- With the World Bank table, the same on both sides, before #2313 -> now: rows given kilograms
  57,424 -> 57,718; 2021-22 uses valued 10,621 -> 10,639 of 11,342, thin 731 -> 725,
  price-implied 392 -> 216; "another unit" 992 -> 974; per-kg hold-out accuracy within x1.25 Region 50.8 -> 50.4%,
  District 62.3 -> 62.2%.  2013-14 to 2018-19 do not move.
- The mutants and the 20-draw Site Q comparison were run before the merge, which changed none of
  the branch's code or test files.

### After the review of `d0639a35d` (code at `061be145c`, n0022, base `d0639a35d`)

- 0 of 575 / 2,411 / 48 / 38 hashes move.  18 of 18 frames equal, with their `attrs` and
  warnings, for calls without `holdout=` (Mali, Burkina Faso, Ethiopia; each arm its own root).
- 23 mutants of the holdout refusals, the warning and the `Quantity_kg` key rule: 23 fail a test.
  With the library's code at `d0639a35d`, 25 of the two files' 59 tests that need no survey
  data fail.
- The withheld tenth's counts in the PR body are reproduced, and warn of nothing.

## §8 PR body

Three additions to how a harvest's uses are valued. Every existing call returns what it did before.

Resolves #2263. Resolves #2289. Also follows up the review of #2314.

### 1. Check a sale's two amounts (#2263)

A sale records a quantity in the seller's unit and, in the EHCVM surveys, the total kilograms sold. `crop_valuation.sale_kg_check(crop_disposition)` compares them. It is a report: it changes nothing, does not say which amount is wrong, and sets no threshold.

Each sale gets one row, with:
- both amounts, and the ratio `Quantity_kg / (Quantity x kilograms per unit)`;
- where the kilograms per unit come from: the unit is the kilogram, the label states a mass, or the median of other sellers;
- how many other households sold that crop, state and unit in that wave, one vote each;
- why there is no comparison, where there is none.

Four Burkina Faso weights are the library's own rate times the quantity. They are marked and never compared, since they would agree by construction.

| 2021-22 | unit of sale | compared | within 2x | over 10x | under 0.1x |
|---|---|---|---|---|---|
| Burkina Faso | kilogram | 242 | 230 | 5 | 2 |
| Burkina Faso | local unit | 1,224 | 1,039 | 16 | 32 |
| Mali | kilogram | 495 | 495 | 0 | 0 |
| Mali | label states a mass | 566 | 440 | 9 | 45 |
| Mali | local unit | 45 | 27 | 2 | 3 |

The kilogram rows match the counts on the issue. Ethiopia has nothing to compare: no reported sale there carries `Quantity_kg`.

### 2. Withhold households from the prices (#2289)

```python
ll.Country('Ethiopia').crop_disposition(valuation='sale_price', holdout=ids)
ll.Feature('crop_disposition')(valuation='sale_price', holdout={'Ethiopia': ids})
```

The named households' sales price nothing, for themselves or anyone else. This covers own-sale prices, medians and their counts, price-implied kilograms, and Ethiopia's section 12 sales. Every row is still served, with recorded sale amounts. The valuation record counts the withheld sales by source and wave, and the households found and not found.

A `holdout=` that would withhold less than it says is refused or warned about:
- a country the call does not read is refused, through `Feature` and `Country` alike. Leaving out a country that is read is fine;
- a mapping of household to flag is refused, and told that ids go in a list;
- ids that are not served, some or all, raise a warning with their number.

No `holdout=` message prints a household id. Ids are those the table serves; a raw id from the survey file may differ.

With a random tenth of households withheld:

| | households | own sales withheld | section 12 sales withheld | their uses above zero with a value, before and after | the same, uses of zero included |
|---|---|---|---|---|---|
| Mali | 240 | 119 | none exist | 733, 731 (of 903) | 1,318, 1,316 |
| Burkina Faso | 206 | 161 | none exist | 1,047, 1,045 (of 1,232) | 1,817, 1,815 |
| Ethiopia | 550 | 1,129 | 677 | 7,856, 7,806 (of 8,439) | 26,192, 26,142 |

A use of zero is always worth zero, so it says nothing about prices.

### 3. Follow-up to the #2314 review

- `DonorSalesMissingWarning` now also fires when a wave's section 12 rows are there but none has a quantity, a value and a unit left. It fires on nothing today.
- New tests catch the changes the review found untested. The rule for when a data test may skip is in one place, `tests/served_data.py`.

### Choices to confirm

1. **Household ids, not a true/false column.** Metrology's `holdout=` takes a flag per row of the frame you pass. Here the library reads the sales itself, and a household with a section 12 sale may have no row to flag. The alternative is to accept both.
2. **`Feature` needs `{country: ids}`.** Ids repeat across countries. The alternative is to apply one list everywhere.
3. **The implausible-value screen (Site Q) judges the remaining sales without the withheld ones.** A withheld sale then cannot reach a prediction by changing the verdict on another sale. A verdict can therefore differ from the default call's: in 20 random draws per country, one remaining sale gained a flag (Ethiopia) and none lost one. The alternative is to keep the default verdicts, which leaves that path open.
4. **`sale_kg_check` is a function you call.** The alternative is to add its summary to every valued call.
5. **`Country('Mali')` refuses a mapping that also names other countries.** The call reads only Mali, so the rest would do nothing. The alternative is to use Mali's part and ignore the others.
6. **Missing ids warn even when only some are missing.** A sample drawn from the whole survey will warn, because some households have no crops. The alternative is to leave the count in the record only.

### Checks

- Default and valued results for Mali, Burkina Faso and Ethiopia are identical to development's at `aa96ade8b`, which this branch includes. The changes since the first review left them, their `attrs` and their warnings as they were.
- Cache hashes moved: 0 of 575 tables, 0 of 2,411 wave tables. A deliberate edit to `harvest_kg_factors` moves Ethiopia's, so the probe works.
- Tests: the crop-valuation test files pass on served data, alone and merged with #2298's branch.
- Deliberate breakages: all 31 caught in the first round, including every one the #2314 review listed, and all 23 of this round's refusals and warnings.

Ethiopia's `CONTENTS.org` now gives the counts with the World Bank factor table as #2313 left them: 10,639 of 11,342 uses valued in 2021-22, up from 10,621. No other wave moved.

`AGENTS.md` gains one approved sentence: a holdout can change another sale's Site Q verdict.

Not included: Ethiopia's gross-output check (#2298), which is on its own branch.

🤖 Generated with [Claude Code](https://claude.com/claude-code)
