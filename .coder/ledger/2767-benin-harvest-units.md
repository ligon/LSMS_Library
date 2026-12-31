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
| Kg harvest / median Kg harvest of the crop and wave (30+) | 2,346 | .04 | .09 | .20 | .48 | 1.0 | 2.08 | 5.3 | 8.9 | 13.4 |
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
