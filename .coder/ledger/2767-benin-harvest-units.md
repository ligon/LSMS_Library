# Prior-Art Ledger — GH #2767, Benin harvests recorded in the wrong unit

**Search tier used:** ripgrep + git floor (GitNexus unavailable).

## §1 Task, restated

Benin `crop_production`, 2018-19 and 2021-22. Some harvests are recorded in `Tonne` or
`Sac (100 Kg)` while the number is plainly kilograms: 5,800 "tonnes" of cotton sold for
275 FCFA a "tonne", where cotton sells at 265 a kilogram. Ruling (@ligon, 2026-12-31):

1. keep the recorded `Quantity` and unit in every row;
2. read the number as kilograms where the household's OWN sale price supports that and
   rules out the recorded unit, labelled as derived;
3. leave kilograms missing, with a flag, where the harvest is physically impossible and
   cannot be corrected: more than 100 tonnes AND more than 50 tonnes per hectare.

## §2 The test, written before its outcomes were computed

Committed in its own commit before the rule was run. What had already been seen: the
maintainer's trial (a factor of three, 23 rows, with its named false matches), the 26
harvests above 100 tonnes, and the spread of ordinary Kg prices, harvests and sale
shares below. The list of rows the new test accepts had not been computed.

**Calibration, on rows harvested or sold in `Kg` only** (never on the sacks and tonnes the
rule judges). A sale's price is `Value_sold / Quantity_sold`; its reference is the median
price of OTHER households' `Kg` sales of the crop in the wave.

| | n | p2.5 | p5 | p10 | p25 | p50 | p75 | p90 | p95 | p97.5 |
|---|---|---|---|---|---|---|---|---|---|---|
| Kg price / reference (30+ other households) | 1,667 | .22 | .47 | .61 | .82 | 1.0 | 1.10 | 1.52 | 2.39 | 10.4 |
| Kg harvest / median Kg harvest of the crop and wave (30+) | 2,246 | .04 | .09 | .20 | .48 | 1.0 | 2.08 | 5.3 | 8.9 | 13.4 |
| share sold, Kg harvest and Kg sale | 1,689 | | .25 | .33 | .61 | .99 | 1.0 | 1.0 | 1.0 | |

**Step 2, all of:**

- *same unit*: harvest and sale carry the same label, and it states a mass over 1 kg
  (`Tonne`, `Sac (N Kg)`);
- *support*: 30 or more other households sold the crop by the `Kg` in the wave;
- *the number fits as kilograms*: price per recorded unit within a factor of 1.5 of the
  reference, which is about p10 to p90 of ordinary Kg prices (77% lie inside);
- *the recorded unit does not*: the same price divided by the unit's mass is below a
  tenth of the reference, under which fewer than 2.5% of ordinary Kg prices fall. With
  the previous condition this can never pass a 5 kg sack, and a 10 kg sack only when
  the number is under the reference, so in effect the rule speaks of 25 kg and up;
- *compatible quantities*: the sale is no larger than the harvest and at least a quarter of
  it (p5 of ordinary Kg rows), and the harvest number lies within a factor of ten of the
  crop's median `Kg` harvest in the wave (30+ harvests; about p5 to p95). The last one is
  what tells "14 sacks, and a price per kilo written where the sale value belongs" from
  "2,000 kg written beside the word sack".

**Step 3, for a row step 2 does not correct:** `Quantity` times the mass its label states
exceeds 100,000 kg, and exceeds 50,000 kg per hectare on the LARGER of the two recorded
areas (GPS where measured, the farmer's estimate), each used only when above 0 and at most
1,000 ha, as `plot_features` does. The larger one, because Benin's GPS areas mix hectares
and square metres: a harvest is blanked only if no recorded area makes it possible. No
usable area (every `Farm-level` row) means no verdict: the kilograms stay, and the case is
counted.

**The sale's kilograms** follow the same two steps on the sale's own number: read as
kilograms with the harvest under step 2; missing under step 3 only where the SALE is itself
over both limits. So a possible sale of an impossible harvest keeps its kilograms, and a
harvest whose only problem is its sale keeps its own.

## §3 Outcome (measured after §2 was committed as `9deffdd1b`; one figure in §2, 2,346, corrected to 2,246)

- Accepted: 6 rows in 2018-19, 7 in 2021-22. The trial changed 23. All five rows the trial
  got wrong or that look like them (38073, 222039, 22107, 345040, 221015) fail.
- **Ordinary labelled sales**: 3,864 sack and tonne sales can be judged. 3,655 have a price
  per stated kilogram within a factor of three of the reference, and none is accepted. That is
  true by construction, since the under-a-tenth condition excludes them all. It is not a
  false-positive rate. The simulations below are the evidence on error.
- **Kg sales relabelled** (1,537 rows harvested and sold in Kg, 893 + 644): called 25 kg,
  50 kg, 100 kg sacks or tonnes, 71% are recovered (68% and 75% by wave); called 10 kg sacks,
  26%.
- **The same sales rewritten as true units** (count = kg / mass, so nothing is mislabelled):
  accepted 5, 3, 1, 1 and 0 times in 1,537 for 10, 25, 50, 100 kg and a tonne. The two price
  conditions alone would give 10, 4, 1, 2 and 2.
- **The band does not decide it**: with everything else fixed, a factor of 1.25 accepts 10,
  1.5 and 2 accept 13, and 3 accepts 15.
- **Unused evidence agrees**: `s16dq05c`, the survey's own kilograms of a 2021-22 sale, equals
  the number of "sacks" on all six accepted sack rows.
- 1.6% of ordinary Kg prices are below a tenth of the reference (§2 said fewer than 2.5%).

## §4 Existing machinery and the reuse decision

| need | decision | reason |
|---|---|---|
| kilograms of a corrected row | reuse `Quantity_kg` / `Quantity_sold_kg` | the `survey_kg` rung serves a registered total on its own row and lends it to no other |
| `KgFactor = 1` | refused | the schema says it is REPORTED, and five of them would become the wave's median weight of a 100 kg sack |
| kilograms missing beside a recorded unit | new, `transformations.KG_WITHHELD_KEYS` | no existing column can say it: a blank or zero `Quantity_kg`, or a refused `KgFactor`, falls through to the label's mass; `u = Unknown` would break step 1 |
| the sale's kilograms | new, two key sets read by `_sold_kg_factors` | `median_price_valuation` does not read `Quantity_sold_kg` by default, and making it do so would move Niger, Mali and Burkina Faso |

Blast radius (`rg`): `harvest_kg_factors` is called by `harvest_kg`, `yield_kg`,
`crop_valuation` (disposition frames, which Benin does not have), Ethiopia's module and the
audit modules; `_sold_kg_factors` by `sold_kg_factors` and `median_price_valuation`. Without
one of Benin's keys neither function changes a value.

Cost: 62 of 641 `_table_cache_hash` values move, 25 of Benin's and all 37 of Ethiopia's, whose
module imports `harvest_kg_factors`. GhanaLSS, Uganda and every other country are unmoved.

## §5 The open questions, answered

Second ruling (@ligon, 2026-12-31T22:01Z): the 12 sales stay withheld; 223028's harvest is read
as kilograms, its own sale (2,000 kg at 200) being the evidence, so the rule accepts a kilogram
sale of the same crop; the five sales about 100 times too large are flagged now with values
unchanged, their correction a follow-up. Built in §6. Still open: `s16dq05c`, and #2301's fit.

The limits were fixed after the trial's false matches had been seen and before the rule was run.
The size limit rejects 22107 alone, one of those matches.

## Phase 3, verification of the first ruling

- Tests ran on the parent commit, `712becdba`; this commit only changes documents. Data-free:
  6,060 passed. One failure, `test_gh1906...test_cli_timeout...`, comes from the runner's own
  `--timeout` timer; that file passes without it (130). Source-backed: 138 passed, 2 skipped.
  Ten more source-backed files, Ethiopia's among them, on `034929953`: 84 passed, 0 skipped.
- 25 mutations of the rule and the ladder. 23 were caught at once. The price rung's got a new
  test that catches it. The last removes a condition that the reference lookup also applies;
  a mutation removing both is caught.
- Cold, warm in a new process, one wave at a time and `Feature()` agree. Every column that
  existed before, except `Derivation`, is identical.
- On the cached `crop_production` of 14 other countries every harvest and sale factor is equal.
  GhanaLSS's cached table is refused by `harvest_kg_factors` before and after, so its only
  evidence is that none of its cache keys move.
- Site Q files the same 8 reports before and after.
- Only `_table_cache_hash` was counted, not `Wave._input_hash`.

## §6 The second ruling (not blind)

223028, 58057, 178031 and the five sales had all been seen before these limits were written, and
the ruling requires 223028. So nothing here is a prediction.

**A sale in Kg.** Harvest in tonnes or `Sac (N Kg)`, sale in `Kg`. The price band (1.5) and the
share sold (a quarter to all) are §2's, unchanged. Two things differ:

- *other sellers: 10, not 30.* Rice has 15. Any floor up to 15 reaches the same rows.
- *the harvest is over 100 tonnes as recorded*, in place of the under-a-tenth price condition. The
  price of a sale in `Kg` says nothing about the harvest's unit. Without this, a band of 2 adds
  75002 (200 sacks of sorghum on 50 ha, 200 Kg sold), which may be true. With it the reach is the
  same at bands of 1.5, 2 and 3; at 1.25, 223028 (1.43) is lost.
- The usual-harvest condition is not asked: rice has 10 harvests in `Kg`, and it changes nothing.

Reach, both waves: 223028 and 58057 of 78 sack harvests with a priced sale in `Kg`; three are over
100 tonnes, and 178031 fails on price (0.3).

False positives. Rewriting 1,660 Kg sales as true sacks with a Kg sale fires 0 times, but almost
none of them is over 100 tonnes, so that check can hardly fail and is not offered as evidence.
What a true sack harvest would need is a sale, by the Kg, of 0.25% to 1% of it: 5 of 1,689 Kg and
5 of 4,550 sack harvests sold that share in their own unit. Of harvests of 10 tonnes or more, 3
of 83 and 5 of 186 sold 1% or less.

**The flag.** §2's conditions on the sale alone, without the same unit or the share. Nine rows,
not the ruling's five: 222039, 221015, 132004 and 376064 meet the same rule. The size condition
leaves out 22107 and 664007 (8 and 1 sacks).

Carrier: a registered key with no value changed, as Cote d'Ivoire's
`s07bq03a-partial-triplet-conversion`. `comparable_sets` compares a sale with a harvest in one
unit and cannot see `Kg` beside sacks or an `Unknown` harvest. A Site Q screen would be new core
code and would make both waves raise under `LSMS_QUANTITY_STRICT`.

Verification: 14 mutations of the new conditions, 13 caught; the other drops `mass_sold > 1`, which
the under-a-tenth price condition implies. Against the first ruling's build 2 `Quantity_kg` and 11
`Derivation` cells differ and nothing else; kilograms sold and Site Q's 8 reports are the same.
25 more hashes move, all Benin's; against #2837 the count is still 62 of 641.
