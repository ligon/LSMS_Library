# Prior-Art Ledger: Ethiopia 2021-22 unit codes (issue 2134, ruling 28)

**Search tier used:** ripgrep + git (GitNexus not available on Savio).

## §1 Task
Ruling 28 (@ligon, 2026-12-22): 2021-22 harvests in unit codes 41, 42, 113 and 6 take the
survey's conversion factor for their code; 43 does not.  Served `u` keeps section 9's name
(option 3 of `sweep-agw-source-checks-20261222.md` §6, the recommendation ruled on).
Base `1ab8d3a92`.  Bundled, so Ethiopia rebuilds once: the five `cluster_features` comments,
the three texts saying no 2021-22 questionnaire is held, and the `reads_stock` test helper.

## §2 Machinery
| symbol | what it does | decision |
|---|---|---|
| `ethiopia._crop_cf_table` | one wave's factor file, decoded | extend: append the ruled codes under section 9's name |
| `ethiopia.crop_conversion_factors` | the table a caller passes | unchanged; carries the new rows |
| `transformations.harvest_kg_factors` / `harvest_kg` / `yield_kg` | join on `(t, j, crop_code, u)` | reuse |
| `crop_valuation` (`crop_disposition(valuation=, shipped_factors=)`) | the same join | reuse; its numbers move too, see §5 |
| `ethiopia.crop_cf_candidates` | 2013-14 only | untouched |

## §3 Definitions
`Ethiopia/_/CONTENTS.org`, "2021-22: unit codes whose labels differ" (issue 2134): a synonym
in `_clean_unit_label` would reach every wave, and 2013-14 has both Zelela and Bunch as units.
So the names are keyed on the wave and the code.

## §4 The ruling's basis, reproduced before coding
Raw files, `1ab8d3a92`: harvest lines 5: 1, 6: 2, 41: 63, 42: 270, 43: 36, 113: 28, 172: 18;
median household kg over factor, 2018-19 then 2021-22: 41 0.52 (66), 0.52 (57); 42 0.38 (162),
0.51 (262); 43 0.58 (78), 0.31 (36); 113 0.41 (146), 0.77 (21); 6 1.02 (12), 1.72 (2).  All equal
to the figures put to the maintainer.  The two waves' national factors are identical.

## §5 Measured, cold, `1ab8d3a92` against `ef978ee06`
- All 25 Ethiopia tables frame-equal.  Hashes: 26 of 575 country tables and 130 of 2,411
  wave tables, all Ethiopia; no build or framework fingerprint.
- Without the table: `harvest_kg`, `yield_kg`, `gross_crop_revenue`, `sold_kg_factors` and
  `crop_disposition(valuation='sale_price')` frame-equal.
- With it, `harvest_kg`: 342 harvests from no factor to the shipped one, 0 to 41,655 kg (by
  code and crop in CONTENTS); no other wave, unit or crop.  2021-22 total 1,845,329 to
  1,886,984 kg (+2.3%).  71,619 to 71,959 plot-crops.
- The same 342 rows, by code and crop (kilograms before: none on every row):

  | code | crop | harvests | quantity | kg per unit | kg after |
  |---|---|---|---|---|---|
  | 41 | Banana | 57 | 232 | 9.6 | 2,227.2 |
  | 42 | Banana | 262 | 1,847 | 17.5 | 32,322.5 |
  | 6 | Tomato | 2 | 115 | 48.5 | 5,575.3 |
  | 113 | Teff | 5 | 15 | 26.1 | 391.2 |
  | 113 | Haricot Beans | 3 | 4 | 24.6 | 98.2 |
  | 113 | Sorghum | 3 | 4 | 24.1 | 96.3 |
  | 113 | Red Kidney Beans | 2 | 17 | 25.1 | 427.1 |
  | 113 | Maize | 2 | 2 | 24.4 | 48.9 |
  | 113 | Coffee | 1 | 10 | 24.8 | 248.1 |
  | 113 | Barley | 1 | 3 | 20.5 | 61.5 |
  | 113 | Horsebeans | 1 | 2 | 25.1 | 50.2 |
  | 113 | Linseed | 1 | 4 | 12.0 | 48.0 |
  | 113 | Chick Pea | 1 | 2 | 21.8 | 43.7 |
  | 113 | Sun Flower | 1 | 2 | 8.4 | 16.9 |
- `kg_estimate_receipt`: without the table equal; with it the same 342 rows move, 41,655 kg.
- `yield_kg`: 340 parcels move, all 2021-22; 207 had no yield before.  Median 2021-22 yield
  1,506.5 to 1,600.8 kg per hectare.
- `crop_disposition(valuation='sale_price', shipped_factors=)`: 294 rows gain shipped
  kilograms, 3,421 to 50,454 kg in total, 92 of them sales (31,128 kg).  92 values move
  (187,854 to 229,130 Birr; 18 are new).  64 are on rows whose kilograms do not move,
  including 3 of code 43: the crop's price per kilogram moved.
- `sweep/crop-disposition-followup-20261223` (`788fd2f74`) merges clean, but states with-table
  figures my base reproduces and this change moves (rows given kilograms 57,424 to 57,718;
  2021-22 uses valued 10,621 to 10,639, thin 731 to 725, price-implied 392 to 216; "another
  unit" 992 to 974).  CONTENTS says so under issue 2134; whichever lands second should
  update the other section.
- Six mutants (add 43; no wave gate; no alias; national rows only; renaming instead of
  adding; the old `reads_stock`) each fail at least one test.

## §6 Residual
- 43: its 36 harvests weigh a third of the Bunch Large factor.  172 and 5: a size and a
  tenfold volume disagreement.  All three need the instrument's unit photographs, not held.
- For code 42 the factor is twice the households' own weights (32,322 against 16,303 kg).
  The ruling was made with the 0.51 ratio in front of it.

## §7 Not verified
- Which label the interviewers' tablets showed.
- The cell positions of the W5 questionnaire quotes: the `.xls` could not be parsed (`xlrd`
  fails on its string table), so the text was read from the file's bytes.
