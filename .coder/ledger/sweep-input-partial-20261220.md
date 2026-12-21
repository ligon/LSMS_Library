# Prior-Art Ledger — sweep-input-partial-20261220 (ruling G11: partial seed / nitrogen totals)

> Per-task ledger. Inherits `STANDING.md`; cites `CLAUDE.md` and
> `lsms_library/data_info.yml` rather than re-copying them.

**Search tier used:** ripgrep + git (floor). The gitnexus MCP server did not
connect this session (connection closed), so every blast-radius claim below
comes from `rg` over `lsms_library/` and `tests/`.

**Base:** `04325397a`. **Branch:** `sweep/input-partial-20261220`.
**Owner:** Sue (input-totals owner).

## §1 Task, restated

`transformations.seed_kg` and `transformations.nitrogen_kg` reduce
`plot_inputs` lines to one total per plot (household, for an EHCVM
`Country` frame). Each multiplies `Quantity` by the plot-input kg ladder
(`_kg_factor_series_with_declared`). `nitrogen_kg` also multiplies by the
nitrogen share from `_nitrogen_shares`. Both then `.dropna()` and
`groupby(...).sum()`. A line with no kilograms therefore vanishes, and the plot
is served the sum of the lines that remain, with no flag. Maintainer ruling G11
(2026-12-20, DECISIONS.org, "Flag them, all countries") asks for this:
**count and name, in `attrs`, the plots whose total omits such a line, in
every country; served values unchanged; a read-path follow-up that holds the
release.** The trigger was PR #2205 (EHCVM-A), which decodes Côte d'Ivoire
2018-19 input quantity code 350 to missing (tier B, #1235). After that PR,
115 seed and 402 nitrogen households hold a lower-bound total.

## §2 Existing machinery (this task's area)

Line anchors are at head `cff6d8509`.

| symbol | path:line | what it does | tested? | reuse / extend / new |
|---|---|---|---|---|
| `nitrogen_kg` | `transformations.py:8012` | per-plot N kg: kg ladder x share, `.dropna()`, sum | yes (`test_867_*`, `test_1696_*`, `test_gh1159_*`, `test_gh1190_*`) | extend (attrs only) |
| `seed_kg` | `transformations.py:8218` | per-plot seed kg, same flow, no share | yes | extend (attrs only) |
| `_kg_factor_series_with_declared` | `transformations.py:6014` | the plot-input kg ladder (KNOWN_METRIC, label parse, declared `unit_kg`, price inference when `Expenditure` exists) | yes | reuse, read only (the record reads its NaN, never recomputes it) |
| `_unit_sentinel_mask` | `transformations.py:5479` | NaN / `Unknown` / `Manquant` unit sentinels | yes | reuse (reason `missing_unit`) |
| `_is_currency_denominated` | `transformations.py:1058` | `Value`-type units | yes | reuse (reason `currency_unit`) |
| `_nitrogen_shares` + its tally | `transformations.py:7672` | label → share; `matched` / `unmatched` / `refused_organic` labels | yes | reuse (scope and the two share reasons) |
| `_warn_nitrogen_coverage` | `transformations.py:7752` | `NutrientCoverageWarning`: refused organic labels plus unmatched labels with a `_FERTILIZER_LABEL_HINTS` stem | yes | reuse its definition of "a fertilizer with no share" (`no_share`), so the warning and the record name the same labels |
| `nitrogen_input_match`, `nitrogen_assumed_share` | `nitrogen_kg` body | existing attrs records: label-level counts, full lists | yes | shape precedent |
| `food_kg_factors` `none_by_reason` | `transformations.py:3379` | the food ladder's `none` partition (`currency_unit`, `missing_unit`, `declared_no_kg`, `cell_has_purchase`, `no_estimate`) | yes | spelling precedent (`currency_unit`, `missing_unit`) |
| Site Q ledger convention (`quantity_audit.py`) | — | count everything, name a bounded sample in the text, put the full list in the report | yes | convention followed (attrs carry every plot) |
| `sampling._FrozenList` | `sampling.py:487` | immutable `list` whose deep copy is itself | yes | reuse (the name lists) |
| `tlu` / `_tlu_species_coverage` | `transformations.py:8432` | the same drop-then-sum pattern; discloses at label level plus `TLUCoverageWarning` | yes | precedent only; out of scope (residual) |

## §3 Definitions & conventions in force

- Ruling G11, DECISIONS.org 2026-12-20: "*flag them, all countries* -- seed_kg / nitrogen_kg count and name the plots whose total omits a line with no kilograms, in attrs; served values unchanged; read-path follow-up that HOLDS the release."
- The plot axis is `plot_id` (CLAUDE.md "The plot axis is `plot_id`, everywhere"). Every plot-grain transform emits it, and so does this record's `levels`.
- The attrs rule (CLAUDE.md "Panel ID Transitive Chains and the `attrs` Flag"): attrs survive an operation only when every input agrees. pandas deep-copies them on every propagation. They must survive `json.dumps`, because `to_parquet` writes them.
- A derived value is first class (CLAUDE.md "Derived Values"). The record only discloses; it filters nothing.
- Malawi Module H acquisitions (`Carrier_role == 'reported_H_component'`, GH #1190) are not applications. `nitrogen_kg` already excludes them. They are not lines of the seed report either.

## §4 Invariants & assumptions (country idiosyncrasies that bear on the counts)

Each country's `_/CONTENTS.org` was read for the input tables. These are the
idiosyncrasies that move the counts:

- **Mali** (`Mali/_/CONTENTS.org:514`, GH #1118): 41,559 EAC-I fertilizer *type* rows carry `Quantity == 0` under a group "yes". They are type-level non-use, so the record counts them as **nil** (`zero_quantity`), not as omissions. Measured: 35,328 nitrogen-scope lines and 1,429 seed lines are nil this way. The `'Inorganic Fertilizer?'` use-answer rows (`:521`) are skipped by `nitrogen_kg` before the record sees them.
- **Nigeria** (`Nigeria/_/CONTENTS.org:3505`): "*The 5,546 no-quantity rows are not inputs at all*". These are seed rows where W1–W3 `s11eq3 = no` (847 / 840 / 934), a yes with no channel quantity, a blank answer, or a W4/W5 tree crop. No `Applied` column separates them, so the record counts all of them as `missing_quantity` (5,570 seed lines in all). **This is an over-count of partial / none seed plots in Nigeria, and is not adjudicated here.** Roughly 2,600 of these lines record that no seed was used.
- **Ethiopia** (`Ethiopia/_/CONTENTS.org:1433`, `:1462`, `:1483`, `:1611`): seed rows are one per (field, crop) from §4, so W1–W3 carry about 13k no-quantity seed lines per wave. Organic inputs (Manure / Compost / Other Organic, 34,207 lines) carry only `Applied`, with no quantity, and are refused a share. Organic lines are read **share first** (`refused_organic`), so they do not swamp `missing_quantity`. 31 fertilizer lines with `Applied == False` are nil.
- **Uganda** (the `seed_kg` docstring and `Uganda/_/CONTENTS.org`): 2009-10 and 2010-11 seed rows record no quantity. Every such plot is `none` (`missing_quantity`), and those two waves have 0 partial plots (pinned by a cache-gated test).
  *[Round 1, PR #2223 review F1; missed by this lane.]* From 2011-12 on, `plot_inputs_for_wave` keeps a seed line for every crop on the AGSEC4A/4B roster (`keep` admits a row with a crop label), and does not read the seed-use question "Did you use any seed or seedlings for this crop?" (`a4aq3` 2011-12, `a4aq16` 2013-14 / 2015-16, `s4aq16` 2018-19 / 2019-20, and the `4b` twins). So a crop grown with no seed is a seed line with no quantity, and the record counts it `missing_quantity`. Measured line by line (below, "Round 1"): 35,075 of 35,871 such lines (97.8%) are answered "No"; 7,337 of 10,195 partial seed plots and 9,905 of 14,095 `none` seed plots omit only such lines. The `uganda.py` comment at the crop-stand colmap (GH #872) already records that this column is the seed-use question.
- **Malawi** (GH #1190): H acquisitions are excluded from the seed report too. Fertilizer lines with `Applied == False` but a quantity are *already summed* by `nitrogen_kg` (served as before). That is outside this ruling and is not changed here.
- **EHCVM `Country` frames** (Benin, CotedIvoire, Guinea-Bissau, Senegal, Togo; CLAUDE.md, plot axis): they have household grain and no plot level, so the transforms' `group_by` is `(t, i)` and the record names households (`levels == ['t', 'i']`). Burkina Faso, Mali and Niger Country frames carry `plot_id`.
- **Côte d'Ivoire** (EHCVM-A's CONTENTS text on `b95f77bdb`, `CotedIvoire/_/CONTENTS.org:1020`): 936 of 1,173 seed households have every seed line at 350, and 115 have some. For nitrogen the figures are 977 and 402 of 2,004. Those counts are over all lines of the listed inputs, organic included, and over households.
- **GhanaLSS** (GH #1108): the bare `Fertilizer` label has no share (`no_share`, 1,089 lines), and its seed rows carry no quantity. Both waves serve 0 rows of each transform.

## §5 Reuse decision and the design choices (settled; none changes a served value)

| choice | decision | reason |
|---|---|---|
| what a "line with no kilograms" is | a line in scope whose per-line kg (or N kg) is NaN, minus the nil classes | the record reads the exact series the transform hands to `.dropna()` (`line_n_kg` / `kg`), so "omitted" and "dropped" cannot drift apart |
| scope, nitrogen | lines with a share, plus unmatched lines that `_warn_nitrogen_coverage` would name (refused organic, or a fertilizer stem) | "a non-fertilizer input is not an omission" (brief); pesticide and seed lines are out |
| nil (not an omission) | `Applied is False`; `Quantity == 0`; share `== 0.0` (TSP, potash, `Other Fertilizer`, CIV `Phosphate`) | the survey or the map says the line adds nothing. Counting them as omissions would flag Mali's 35k type rows |
| reasons, and their order | `refused_organic`, `no_share`, `missing_quantity`, `missing_unit`, `currency_unit`, `no_unit_factor`; first that holds | this follows the transform's own order: share first, then mass. Read quantity-first, Ethiopia's 34,207 organic lines (no quantity) would be counted as `missing_quantity`. The advisor suggested quantity-first; the transform-order argument decided it. A mutant flipping it is caught |
| `currency_unit` | kept as a reason although it fires 0 times today | the ladder refuses currency units by design (`_is_currency_denominated`). A `Value` input line would land there, and a test pins it |
| grain | the transform's own `group_by`; `plots_*` and `households_*` both; `partial` (served, omits a line) vs `none` (omits a line, no row) | brief; household counts drop the plot level |
| attrs shape | `attrs['seed_partial_plots']` and `attrs['nitrogen_partial_plots']`, **always present** (a clean frame carries zeros), JSON-safe; `by_wave` nested `{country: {t: ...}}` when the frame is pooled, as `survey_kg_rows_by_wave` is | follows `nitrogen_input_match` (always present). A key that is sometimes absent cannot be told apart from an old version |
| names | every plot, under each reason it omits a line for, as `[key, ...]` lists | ruling: "name the plots"; the full list is the Site Q convention |
| copy cost | the name lists are `sampling._FrozenList` (deep copy is identity) | measured: plain lists made `reset_index` of Uganda's `seed_kg` 289 ms against 5 ms; frozen, 1.99 ms against 1.87 ms |
| warning | **none; attrs only** (§6 Q1) | see below |
| kilograms the omitted lines would add | **unknown; not estimated** | ruling; the record says so in its docstring |

**Why attrs only, with the numbers.** The ruling says "in attrs".
Corpus-wide (table below), **10.1% of served seed plots (24,596 of 244,280)
and 27.3% of served nitrogen plots (29,136 of 106,750) are partial**. Only
774 of those nitrogen plots (0.7% of served) are partial for a mass reason;
the rest omit only organic or unkeyed-fertilizer lines. Those
shares are large, so the brief's default does not settle it alone. Three facts
do:

1. **A warning would carry no information.** It would fire on 13 of 14 countries' `seed_kg` (all but Guinea-Bissau, which has no seed lines) and on all 14 `nitrogen_kg` calls. Every `fertilizer_rate` call would also fire, because it calls `nitrogen_kg`. CLAUDE.md's Site R rationale is that a warning nobody reads is how #323 survived its first fix.
2. **For nitrogen it would be a second warning.** 28,362 of the 29,136 partial nitrogen plots (97.3%) omit only `refused_organic` / `no_share` lines. `NutrientCoverageWarning` already warns about those, naming the labels. The other 774 plots (0.7% of served) are partial for a mass reason.
3. **The large seed shares are documented country idiosyncrasies**: Uganda's no-quantity seed rows, Ethiopia's (field, crop) seed rows, Malawi's `Other (Specify)` unit and Niger's `Tiya`. A per-call warning would repeat them on every read.
   *[Round 1 correction.]* "Documented" was too generous for Uganda. What `CONTENTS.org` documents is that 2009-10 and 2010-11 record no seed quantity. It does not say that from 2011-12 on most of Uganda's no-quantity seed lines are crops on which the household used no seed, so that their plots' totals omit nothing (round 1, below). A warning would have repeated that over-count, not explained it.

If the maintainer wants a warning anyway, the natural one is a
`SeedCoverageWarning` modelled on `TLUCoverageWarning`. It would name the top
reasons, and it would fire on the calls listed above.

---

## Measurements

All cold, in private data roots on n0168.savio4 (job 43569066):

- base `04325397a` (step `ip-base-build`);
- head `e45e21910` (step `ip-head-build`);
- `4a3bcecfc` / `9b993500d` for the checks.

The scripts are in `/global/scratch/users/ligon/tmp/sue-compute/scripts-ip/`.
Outputs are in `/global/scratch/users/ligon/tmp/sue-compute/out/ip-*`.

**Frame equality (every plot_inputs country, 14).** `plot_inputs` base vs
head is equal on values, index, dtypes and attrs. `seed_kg` and `nitrogen_kg`
base vs head are equal on values, index and dtypes (`check_exact`). Their
attrs differ only by the new key. **Other tables were not rebuilt.** Their
equality rests on two facts. First, no build calls the changed functions: `rg`
finds `seed_kg` / `nitrogen_kg` called only by `fertilizer_rate`
(`transformations.py:9710`, `:9716`) and by tests. Second, 0 cache hashes
moved (§ Hashes). `fertilizer_rate` itself is checked on real data by
`test_867_nitrogen_content` against the warm head root (§ Tests). Base rows /
head rows:

| country | plot_inputs | seed_kg | nitrogen_kg |
|---|---:|---:|---:|
| Benin | 21,973 | 4,475 | 3,679 |
| Burkina_Faso | 161,056 | 5,003 | 7,291 |
| CotedIvoire | 25,907 | 3,231 | 3,886 |
| Ethiopia | 180,526 | 60,530 | 22,458 |
| GhanaLSS | 11,282 | 0 | 0 |
| Guinea-Bissau | 5,534 | 0 | 188 |
| Malawi | 301,807 | 85,148 | 47,389 |
| Mali | 294,636 | 36,395 | 7,654 |
| Niger | 97,353 | 1,595 | 2,252 |
| Nigeria | 96,620 | 4,888 | 4,359 |
| Senegal | 19,284 | 2,941 | 982 |
| Tanzania | 9,815 | 4,379 | 725 |
| Togo | 29,772 | 6,102 | 4,455 |
| Uganda | 149,745 | 29,593 | 1,432 |

The transforms were also re-run at `9b993500d` on the base pickles. Their
records are identical (`json` equality, 28 of 28) to those of the
pre-optimisation patch. Partition checks hold on every country:

- `lines == used + nil + omitted`;
- `plots_served == len(result)`;
- every `partial` plot is a served row;
- no `none` plot is.

**What the omitted lines would add, in kilograms: unknown.** Nothing in the
survey gives their mass, and the ruling forbids imputing it.

Counts below are plots (households in the `hh` columns; for the EHCVM household-grain frames the two coincide). `partial`: a total is served and omits a line. `none`: no row is served and a line was omitted. Reasons abbreviate `refused_organic` (organic), `no_share`, `missing_quantity` (no qty), `missing_unit` (no unit), `currency_unit` and `no_unit_factor` (no factor). Source: `out/ip-cmp/compare.md` (head cold build).

### `seed_kg`: partial and none, per country and wave

| country | wave | served | partial | none | hh partial | hh none | lines omitted, by reason |
|---|---|---:|---:|---:|---:|---:|---|
| Benin | 2018-19 | | 311 | 49 | 311 | 49 | no unit 1, no factor 369 |
| Benin | 2021-22 | | 291 | 56 | 291 | 56 | no factor 365 |
| **Benin** | all | 4,475 | 602 | 105 | 602 | 105 | no unit 1, no factor 734; lines 8,695, used 7,960, nil: - |
| Burkina_Faso | 2018-19 | | 41 | 8 | 41 | 8 | no factor 54 |
| Burkina_Faso | 2021-22 | | 368 | 1,229 | 368 | 1,229 | no factor 4,764 |
| **Burkina_Faso** | all | 5,003 | 409 | 1,237 | 409 | 1,237 | no factor 4,818; lines 18,422, used 13,604, nil: - |
| CotedIvoire | 2018-19 | | 18 | 51 | 18 | 51 | no qty 1, no factor 72 |
| CotedIvoire | 2021-22 | | 108 | 111 | 108 | 111 | no qty 7, no unit 2, no factor 218 |
| **CotedIvoire** | all | 3,231 | 126 | 162 | 126 | 162 | no qty 8, no unit 2, no factor 290; lines 6,435, used 6,135, nil: - |
| Ethiopia | 2011-12 | | 1,478 | 9,022 | 797 | 1,996 | no qty 13,936 |
| Ethiopia | 2013-14 | | 1,531 | 7,383 | 830 | 2,033 | no qty 12,416 |
| Ethiopia | 2015-16 | | 1,417 | 8,182 | 775 | 2,013 | no qty 13,473 |
| Ethiopia | 2018-19 | | 72 | 196 | 59 | 137 | no qty 276 |
| Ethiopia | 2021-22 | | 146 | 214 | 102 | 167 | no qty 379 |
| **Ethiopia** | all | 60,530 | 4,644 | 24,997 | 2,563 | 6,346 | no qty 40,480; lines 108,339, used 67,859, nil: - |
| GhanaLSS | 1987-88 | | 0 | 1,106 | 0 | 1,106 | no qty 2,018 |
| GhanaLSS | 1988-89 | | 0 | 1,297 | 0 | 1,297 | no qty 2,353 |
| **GhanaLSS** | all | 0 | 0 | 2,403 | 0 | 2,403 | no qty 4,371; lines 4,371, used 0, nil: - |
| **Guinea-Bissau** | all | 0 | 0 | 0 | 0 | 0 | -; lines 0, used 0, nil: - |
| Malawi | 2010-11 | | 95 | 202 | 87 | 192 | no qty 181, no unit 3, no factor 141 |
| Malawi | 2013-14 | | 43 | 31 | 38 | 31 | no unit 3, no factor 71 |
| Malawi | 2016-17 | | 1,130 | 589 | 978 | 447 | no qty 24, no unit 3, no factor 2,175 |
| Malawi | 2019-20 | | 2,570 | 738 | 1,938 | 563 | no unit 3, no factor 4,113 |
| Malawi | 2024-25 | | 1,392 | 523 | 1,081 | 400 | no unit 1, no factor 2,492 |
| **Malawi** | all | 85,148 | 5,230 | 2,083 | 4,122 | 1,633 | no qty 205, no unit 13, no factor 8,992; lines 148,794, used 139,502, nil: zero_quantity 82 |
| Mali | 2014-15 | | 21 | 166 | 10 | 46 | no qty 195 |
| Mali | 2017-18 | | 1 | 276 | 1 | 179 | no qty 278 |
| Mali | 2018-19 | | 15 | 9 | 15 | 9 | no qty 3, no factor 23 |
| Mali | 2021-22 | | 16 | 3 | 16 | 3 | no qty 1, no factor 18 |
| **Mali** | all | 36,395 | 53 | 454 | 42 | 237 | no qty 477, no factor 41; lines 44,080, used 42,133, nil: zero_quantity 1,429 |
| Niger | 2011-12 | | 516 | 1,456 | 516 | 1,456 | no unit 19, no factor 5,942 |
| Niger | 2014-15 | | 271 | 1,744 | 271 | 1,744 | no factor 5,501 |
| Niger | 2018-19 | | 255 | 3,246 | 255 | 3,246 | no unit 2, no factor 8,697 |
| Niger | 2021-22 | | 131 | 3,316 | 131 | 3,316 | no factor 8,980 |
| **Niger** | all | 1,595 | 1,173 | 9,762 | 1,173 | 9,762 | no unit 21, no factor 29,120; lines 31,694, used 2,535, nil: zero_quantity 18 |
| Nigeria | 2010Q3 | | 472 | 2,436 | 380 | 1,383 | no qty 1,650, no unit 73, no factor 4,264 |
| Nigeria | 2012Q3 | | 324 | 4,504 | 277 | 2,475 | no qty 1,242, no unit 15, no factor 9,194 |
| Nigeria | 2015Q3 | | 44 | 5,554 | 36 | 2,802 | no qty 1,100, no unit 20, no factor 10,409 |
| Nigeria | 2018Q3 | | 60 | 8,242 | 50 | 3,468 | no qty 1,086, no factor 13,970 |
| Nigeria | 2023Q3 | | 26 | 5,997 | 25 | 3,315 | no qty 492, no factor 9,911 |
| **Nigeria** | all | 4,888 | 926 | 26,733 | 768 | 13,443 | no qty 5,570, no unit 108, no factor 47,748; lines 61,979, used 8,538, nil: zero_quantity 15 |
| Senegal | 2018-19 | | 127 | 69 | 127 | 69 | no qty 4, no factor 226 |
| Senegal | 2021-22 | | 331 | 1,857 | 331 | 1,857 | no qty 16, no factor 4,183 |
| **Senegal** | all | 2,941 | 458 | 1,926 | 458 | 1,926 | no qty 20, no factor 4,409; lines 10,174, used 5,745, nil: - |
| Tanzania | 2019-20 | | 53 | 76 | 52 | 70 | no qty 14, no unit 73, no factor 62 |
| Tanzania | 2020-21 | | 205 | 208 | 190 | 172 | no qty 5, no unit 302, no factor 190 |
| **Tanzania** | all | 4,379 | 258 | 284 | 242 | 242 | no qty 19, no unit 375, no factor 252; lines 6,985, used 6,329, nil: zero_quantity 10 |
| Togo | 2018 | | 405 | 84 | 405 | 84 | no unit 4, no factor 617 |
| Togo | 2021-22 | | 117 | 3 | 117 | 3 | no unit 1, no factor 124 |
| **Togo** | all | 6,102 | 522 | 87 | 522 | 87 | no unit 5, no factor 741; lines 15,386, used 14,640, nil: - |
| Uganda | 2009-10 | | 0 | 10,351 | 0 | 2,335 | no qty 23,719 |
| Uganda | 2010-11 | | 0 | 9,109 | 0 | 2,135 | no qty 22,059 |
| Uganda | 2011-12 | | 2,335 | 2,961 | 1,413 | 1,427 | no qty 7,982, no unit 55, no factor 1,550 |
| Uganda | 2013-14 | | 2,281 | 3,305 | 1,479 | 1,551 | no qty 8,190, no unit 17, no factor 1,749 |
| Uganda | 2015-16 | | 2,272 | 3,185 | 1,441 | 1,600 | no qty 8,427, no unit 14, no factor 1,436 |
| Uganda | 2018-19 | | 1,595 | 2,642 | 1,103 | 1,428 | no qty 5,652, no unit 398, no factor 799 |
| Uganda | 2019-20 | | 1,712 | 2,002 | 1,221 | 1,208 | no qty 5,620, no unit 580, no factor 1,536 |
| **Uganda** | all | 29,593 | 10,195 | 33,555 | 6,657 | 11,684 | no qty 81,649, no unit 1,064, no factor 7,070; lines 139,457, used 49,668, nil: zero_quantity 6 |

Corpus seed_kg: served 244,280, partial 24,596 (10.1% of served), none 103,788

Partial plots by reason (a plot with two reasons counts under both):

| country | organic | no share | no qty | no unit | currency | no factor | only organic / no share |
|---|---:|---:|---:|---:|---:|---:|---:|
| Benin |  |  | 0 | 0 | 0 | 602 | 0 |
| Burkina_Faso |  |  | 0 | 0 | 0 | 409 | 0 |
| CotedIvoire |  |  | 2 | 1 | 0 | 123 | 0 |
| Ethiopia |  |  | 4,644 | 0 | 0 | 0 | 0 |
| GhanaLSS |  |  | 0 | 0 | 0 | 0 | 0 |
| Guinea-Bissau |  |  | 0 | 0 | 0 | 0 | 0 |
| Malawi |  |  | 44 | 9 | 0 | 5,179 | 0 |
| Mali |  |  | 24 | 0 | 0 | 29 | 0 |
| Niger |  |  | 0 | 2 | 0 | 1,172 | 0 |
| Nigeria |  |  | 294 | 10 | 0 | 694 | 0 |
| Senegal |  |  | 2 | 0 | 0 | 456 | 0 |
| Tanzania |  |  | 0 | 151 | 0 | 118 | 0 |
| Togo |  |  | 0 | 0 | 0 | 522 | 0 |
| Uganda |  |  | 8,312 | 223 | 0 | 2,312 | 0 |

### `nitrogen_kg`: partial and none, per country and wave

| country | wave | served | partial | none | hh partial | hh none | lines omitted, by reason |
|---|---|---:|---:|---:|---:|---:|---|
| Benin | 2018-19 | | 204 | 146 | 204 | 146 | organic 429, no factor 6 |
| Benin | 2021-22 | | 248 | 212 | 248 | 212 | organic 536, no factor 24 |
| **Benin** | all | 3,679 | 452 | 358 | 452 | 358 | organic 965, no factor 30; lines 8,312, used 7,317, nil: - |
| Burkina_Faso | 2018-19 | | 2,091 | 6,020 | 1,416 | 2,848 | organic 7,633, no factor 3,957 |
| Burkina_Faso | 2021-22 | | 1,201 | 2,771 | 846 | 1,434 | organic 3,142, no factor 2,598 |
| **Burkina_Faso** | all | 7,291 | 3,292 | 8,791 | 2,262 | 4,282 | organic 10,775, no factor 6,555; lines 46,825, used 11,841, nil: zero_quantity 17,495, zero_share 159 |
| CotedIvoire | 2018-19 | | 236 | 240 | 236 | 240 | organic 494, no factor 27 |
| CotedIvoire | 2021-22 | | 292 | 244 | 292 | 244 | organic 572, no qty 3, no factor 11 |
| **CotedIvoire** | all | 3,886 | 528 | 484 | 528 | 484 | organic 1,066, no qty 3, no factor 38; lines 7,064, used 5,957, nil: - |
| Ethiopia | 2011-12 | | 1,003 | 5,655 | 455 | 1,485 | organic 8,560, no qty 41 |
| Ethiopia | 2013-14 | | 1,179 | 6,074 | 550 | 1,674 | organic 8,213, no qty 51 |
| Ethiopia | 2015-16 | | 1,276 | 5,770 | 575 | 1,641 | organic 8,070 |
| Ethiopia | 2018-19 | | 960 | 3,545 | 461 | 1,160 | organic 4,998 |
| Ethiopia | 2021-22 | | 724 | 3,205 | 370 | 938 | organic 4,366 |
| **Ethiopia** | all | 22,458 | 5,142 | 24,249 | 2,411 | 6,898 | organic 34,207, no qty 92; lines 69,024, used 34,694, nil: not_applied 31 |
| GhanaLSS | 1987-88 | | 0 | 412 | 0 | 412 | organic 178, no share 529 |
| GhanaLSS | 1988-89 | | 0 | 484 | 0 | 484 | organic 265, no share 560 |
| **GhanaLSS** | all | 0 | 0 | 896 | 0 | 896 | organic 443, no share 1,089; lines 1,534, used 0, nil: zero_quantity 2 |
| Guinea-Bissau | 2018-19 | | 120 | 331 | 120 | 331 | organic 515, no share 41, no factor 29 |
| **Guinea-Bissau** | all | 188 | 120 | 331 | 120 | 331 | organic 515, no share 41, no factor 29; lines 849, used 257, nil: zero_share 7 |
| Malawi | 2010-11 | | 1,460 | 541 | 1,230 | 482 | organic 1,991, no qty 11 |
| Malawi | 2013-14 | | 615 | 215 | 493 | 179 | organic 822, no qty 11 |
| Malawi | 2016-17 | | 2,321 | 1,303 | 1,929 | 1,164 | organic 3,617, no qty 16 |
| Malawi | 2019-20 | | 3,015 | 1,630 | 2,385 | 1,362 | organic 4,645 |
| Malawi | 2024-25 | | 3,677 | 2,501 | 2,917 | 2,047 | organic 6,178 |
| **Malawi** | all | 47,389 | 11,088 | 6,190 | 8,954 | 5,234 | organic 17,253, no qty 38; lines 87,496, used 70,204, nil: zero_share 1 |
| Mali | 2014-15 | | 755 | 3,291 | 308 | 1,267 | organic 3,753, no share 602, no qty 3, no unit 92, no factor 1,790 |
| Mali | 2017-18 | | 870 | 11,775 | 389 | 4,421 | organic 10,990, no share 1,092, no qty 40, no factor 7,950 |
| Mali | 2018-19 | | 1,734 | 4,234 | 1,245 | 2,056 | organic 5,056, no share 1,241, no factor 4,214 |
| Mali | 2021-22 | | 1,611 | 3,285 | 1,162 | 1,717 | organic 3,722, no share 1,406, no factor 2,743 |
| **Mali** | all | 7,654 | 4,970 | 22,585 | 3,104 | 9,461 | organic 23,521, no share 4,341, no qty 43, no unit 92, no factor 16,697; lines 92,242, used 12,220, nil: zero_quantity 35,328 |
| Niger | 2011-12 | | 253 | 856 | 253 | 856 | organic 1,204, no unit 1, no factor 179 |
| Niger | 2014-15 | | 181 | 1,014 | 181 | 1,014 | organic 1,128, no factor 261 |
| Niger | 2018-19 | | 496 | 4,912 | 349 | 2,179 | organic 5,785, no factor 1,097 |
| Niger | 2021-22 | | 355 | 3,451 | 197 | 1,719 | organic 4,238, no factor 450 |
| **Niger** | all | 2,252 | 1,285 | 10,233 | 980 | 5,768 | organic 12,355, no unit 1, no factor 1,987; lines 22,208, used 2,986, nil: zero_quantity 4,849, zero_share 30 |
| Nigeria | 2010Q3 | | 21 | 177 | 17 | 132 | organic 126, no share 66, no qty 7 |
| Nigeria | 2012Q3 | | 0 | 183 | 0 | 140 | organic 117, no share 8, no qty 59 |
| Nigeria | 2015Q3 | | 712 | 598 | 447 | 378 | organic 1,285, no share 35 |
| Nigeria | 2018Q3 | | 19 | 3,401 | 14 | 1,649 | organic 1,628, no share 36, no factor 3,540 |
| Nigeria | 2023Q3 | | 15 | 2,007 | 13 | 1,232 | organic 993, no share 25, no factor 1,934 |
| **Nigeria** | all | 4,359 | 767 | 6,366 | 491 | 3,531 | organic 4,149, no share 170, no qty 66, no factor 5,474; lines 14,333, used 4,474, nil: - |
| Senegal | 2018-19 | | 477 | 1,108 | 477 | 1,108 | organic 1,675, no factor 598 |
| Senegal | 2021-22 | | 50 | 1,844 | 50 | 1,844 | organic 1,663, no qty 1, no factor 1,609 |
| **Senegal** | all | 982 | 527 | 2,952 | 527 | 2,952 | organic 3,338, no qty 1, no factor 2,207; lines 7,011, used 1,376, nil: zero_share 89 |
| Tanzania | 2019-20 | | 11 | 85 | 10 | 74 | organic 96 |
| Tanzania | 2020-21 | | 126 | 505 | 115 | 421 | organic 631 |
| **Tanzania** | all | 725 | 137 | 590 | 125 | 495 | organic 727; lines 1,787, used 1,060, nil: - |
| Togo | 2018 | | 352 | 145 | 352 | 145 | organic 554, no unit 4, no factor 44 |
| Togo | 2021-22 | | 281 | 111 | 281 | 111 | organic 423, no factor 30 |
| **Togo** | all | 4,455 | 633 | 256 | 633 | 256 | organic 977, no unit 4, no factor 74; lines 9,604, used 8,549, nil: - |
| Uganda | 2009-10 | | 30 | 593 | 20 | 361 | organic 789 |
| Uganda | 2010-11 | | 24 | 487 | 14 | 338 | organic 643, no qty 1 |
| Uganda | 2011-12 | | 25 | 459 | 20 | 333 | organic 595 |
| Uganda | 2013-14 | | 19 | 377 | 16 | 255 | organic 453 |
| Uganda | 2015-16 | | 16 | 303 | 14 | 239 | organic 372, no qty 2 |
| Uganda | 2018-19 | | 34 | 462 | 28 | 311 | organic 555, no qty 4 |
| Uganda | 2019-20 | | 47 | 401 | 39 | 319 | organic 559, no qty 1, no unit 4 |
| **Uganda** | all | 1,432 | 195 | 3,082 | 151 | 2,156 | organic 3,966, no qty 8, no unit 4; lines 5,543, used 1,562, nil: zero_quantity 1, zero_share 2 |

Corpus nitrogen_kg: served 106,750, partial 29,136 (27.3% of served), none 87,363

Partial plots by reason (a plot with two reasons counts under both):

| country | organic | no share | no qty | no unit | currency | no factor | only organic / no share |
|---|---:|---:|---:|---:|---:|---:|---:|
| Benin | 448 | 0 | 0 | 0 | 0 | 5 | 447 |
| Burkina_Faso | 3,221 | 0 | 0 | 0 | 0 | 112 | 3,180 |
| CotedIvoire | 523 | 0 | 0 | 0 | 0 | 12 | 516 |
| Ethiopia | 5,110 | 0 | 42 | 0 | 0 | 0 | 5,100 |
| GhanaLSS | 0 | 0 | 0 | 0 | 0 | 0 | 0 |
| Guinea-Bissau | 110 | 24 | 0 | 0 | 0 | 2 | 118 |
| Malawi | 11,078 | 0 | 12 | 0 | 0 | 0 | 11,076 |
| Mali | 3,996 | 1,771 | 9 | 19 | 0 | 374 | 4,571 |
| Niger | 1,263 | 0 | 0 | 1 | 0 | 79 | 1,205 |
| Nigeria | 758 | 7 | 1 | 0 | 0 | 3 | 763 |
| Senegal | 480 | 0 | 0 | 0 | 0 | 94 | 433 |
| Tanzania | 137 | 0 | 0 | 0 | 0 | 0 | 137 |
| Togo | 624 | 0 | 0 | 0 | 0 | 11 | 622 |
| Uganda | 194 | 0 | 1 | 0 | 0 | 0 | 194 |

### Côte d'Ivoire 2018-19: reproducing 115 / 402

EHCVM-A's script `scripts-ehcvma/civ1235b.py` was run **unchanged** (BEFORE
= base pickles, AFTER = a cold build of a scratch merge of
`sweep/ehcvm-a-20261220` `b95f77bdb` with this lane's code as of
`e45e21910`, step `ip-civm1`). Its 115 / 402 lines are computed from the
BEFORE `plot_inputs` alone: households with some lines at `Quantity == 350`.
The merge enters only through this lane's bridge below. The `e45e21910` code
and the final head give identical records (re-run on the 14 base pickles at
`9b993500d`: 28 of 28 equal). It prints
`Seed households 1173 all lines 350 936 some 350 (partial total now) 115` and
`nitrogen inputs households 2004 all lines 350 977 some 350 (partial total now) 402`.
Both are **reproduced exactly**.

This record's 2018-19 figures:

| | base development | after #2205 |
|---|---|---|
| `seed_kg` partial / none households | 18 / 51 | 100 / 1,003 |
| `nitrogen_kg` partial / none households | 236 / 240 | 398 / 1,166 |

Base `seed_kg` omits `missing_quantity` 1 and `no_unit_factor` 72 lines.
Base `nitrogen_kg` omits `refused_organic` 494 and `no_unit_factor` 27.
After #2205, seed omits `missing_quantity` 1,766; nitrogen omits
`missing_quantity` 1,714.

**Bridge, seed.** All 115 "some 350" households are named:

- 99 are `partial`, all for `missing_quantity` (98 newly so; 1 was already partial at base).
- 16 are `none`. Each was partial at base, and its remaining seed lines already had no kilograms there. The wave's 72 no-factor seed lines are all `Charrette`, and one line has no quantity. Once the 350 lines lose their quantity, nothing is served.

All 936 "all 350" households are `none`. One partial household is not in the
115; it was already partial at base.

**Bridge, nitrogen.** EHCVM-A counts the six inputs `Urea`, `NPK`, `DAP`,
`Phosphate`, `Organic manure` and `Organic compost` over households. Of its
402 "some 350" households:

- 331 are `partial` (312 for `missing_quantity`, every one of them in the 402);
- 71 are `none`;
- 122 of the 402 were already partial at base. An organic line is `refused_organic` whatever its quantity, and the wave also has 27 fertilizer lines with no kg factor.

Of the 977 "all 350" households, 964 are `none`. The other 13 hold only
`Phosphate` lines. The map gives `Phosphate` share 0.0, so those lines are
nil and the households have no nitrogen to lose. 67 partial households are
not in the 402, and all were already partial at base. 33 of
the 402 have their 350 on an organic line. So **the decode makes 98 seed and
276 nitrogen households newly partial, and 952 / 926 newly have no row.** The
115 / 402 figures count households with some lines at 350; this record counts
plots whose total actually omits a line.

### Cost

- **Transform time** (best of 3, base pickles, step `ip-final1` at `9b993500d`):

  | country, transform | with the record | without | added |
  |---|---:|---:|---:|
  | Uganda `seed_kg` | 0.489 s | 0.204 s | +0.285 s |
  | Uganda `nitrogen_kg` | 0.513 s | 0.260 s | +0.253 s |
  | Malawi `seed_kg` | 0.825 s | 0.572 s | +0.253 s |
  | Malawi `nitrogen_kg` | 1.102 s | 0.651 s | +0.450 s |
  | Mali `seed_kg` | 0.144 s | 0.068 s | +0.076 s |
  | Mali `nitrogen_kg` | 0.622 s | 0.339 s | +0.283 s |
  | Ethiopia `seed_kg` | 0.352 s | 0.143 s | +0.208 s |
  | Ethiopia `nitrogen_kg` | 0.608 s | 0.310 s | +0.298 s |
  | Nigeria `seed_kg` | 0.220 s | 0.074 s | +0.147 s |
  | Nigeria `nitrogen_kg` | 0.295 s | 0.158 s | +0.137 s |

  The record roughly doubles these sub-second transforms; the largest addition is 0.45 s.
  - The first version froze the lists through `sampling._freeze`. Its per-scalar `Mapping` check cost 1.1 s of 1.6 s on Uganda seed. Building `_FrozenList` directly removed that (commit `9b993500d`).
- **attrs copy:**
  - Uganda `seed_kg`, the largest record (2.2 MB as JSON, 43,750 named plots): `copy.deepcopy(attrs)` takes 0.08 ms. `reset_index` takes 1.99 ms against 1.87 ms without the key (at `9b993500d`). Malawi `nitrogen_kg`: 2.30 ms against 2.23 ms.
  - Before freezing (plain lists): 241 ms deep copy and 289 ms `reset_index`.
- **`fertilizer_rate`** calls `nitrogen_kg`, so it pays the record's time. It drops the record at its merge, as it drops every numerator attr except `nitrogen_assumed_share`. Carrying it is in the residual.

### Hashes

Measured with `scripts-ugr/hashprobe.py` / `hashcmp.py` over 559 `_table_cache_hash`, 2,345 `Wave._input_hash`, 45 `build_transforms_fingerprint` and 38 `framework_imports_fingerprint` values:

| probe | table | wave | btf | fwimp |
|---|---|---|---|---|
| base `04325397a` → head `e45e21910` | 0 / 559 | 0 / 2,345 | 0 / 45 | 0 / 38 |
| head + a no-op in `nitrogen_kg`, `seed_kg` and `_partial_plot_record` | 0 / 559 | 0 / 2,345 | 0 / 45 | 0 / 38 |
| head + a no-op in `food_kg_factors` (positive control) | 75 / 559 (Ethiopia 25, GhanaLSS 22, Uganda 28) | 503 / 2,345 (125 / 154 / 224) | 0 / 45 | 3 / 38 (the same three) |

`transformations.py` reaches `framework_imports_fingerprint` for Ethiopia,
GhanaLSS and Uganda through `food_quantities_from_acquired`. That closure
does not contain `seed_kg`, `nitrogen_kg` or the new helper: no country
script calls them. **No cache moves, and no other lane's country moves.**

### Tests and mutants

- New file `tests/test_partial_input_plots.py`: 19 tests.
  - Data-free tests cover every reason, every nil class, partial vs none, a plot with two reasons, the partition, JSON / parquet round trip, the frozen lists, country pooling, household grain, the legacy `plot` spelling, H components, use answers and non-fertilizer labels. They also pin served frames against explicit values.
  - Two cache-gated (`requires_s3`) tests build real data: Uganda `seed_kg` (2009-10 and 2010-11 all `none` for `missing_quantity`) and Mali `nitrogen_kg` (zero-quantity type rows nil).
- Two existing tests compared `attrs` exactly against the pre-ruling record set. Each got a narrow edit: it now sets the new key aside and checks it separately.
  - `tests/test_gh1190_selected_farm_carrier.py::test_nitrogen_exact_old_role_absent_and_other_country_behavior`;
  - `tests/test_1696_dap_catchall_nitrogen.py::test_the_relabelled_dap_path_is_unchanged_and_records_nothing`.
- Targeted run (every test file naming `seed_kg`, `nitrogen_kg` or `fertilizer_rate`, plus `test_build_transform_hash.py`): `-n 6 --dist=loadfile`, BLAS pinned. At `9b993500d`: **962 passed, 13 skipped, 0 failed** (`out/ip-final1/pytest.txt`). Every skip is a pre-existing "not warm here" gate in `test_863`, `test_867` or `test_nigeria_sold_unit`. This lane's two `requires_s3` tests ran and passed. They built Uganda and Mali cold in the step's private root.
- **Against a warm root** (step `ip-warm`, at `328beb80a`, `LSMS_DATA_DIR` = the head cold-build root, which no hash has moved since): **966 passed, 9 skipped, 0 failed**. The four `test_867_nitrogen_content` real-data checks (Ethiopia, Malawi `plot_inputs`, including `fertilizer_rate`) now run and pass. The 9 remaining skips need tables this lane did not build (Malawi livestock / food_acquired / plot_features / crop_production, Uganda and Nigeria crop_production).
- Mutants (`scripts-ip/mutants.py`; each must make the data-free tests fail): **14 of 14 caught** (`out/ip-final1/mutants.txt`):

  - a zero-quantity line counted as an omission;
  - `Applied` False not nil;
  - a zero share not nil;
  - quantity read before share;
  - the `no_share` reason dropped;
  - a sentinel unit read as no factor;
  - a currency unit read as no factor;
  - numpy scalars left in the keys;
  - name lists not frozen;
  - inner keys not frozen;
  - the plot level not canonicalised;
  - `by_wave` not nested by country;
  - H acquisitions read as seed lines;
  - a served value changed (a `none` plot served 0).

  Two earlier mutants were equivalent and were replaced:

  - "keys as tuples": `_FrozenList` / `_freeze` turn tuples into lists.
  - "numpy scalars left in the keys", tested only end to end: pandas' MultiIndex iteration already yields Python scalars. A direct unit test of `_json_key` now catches it.

### Merge-tree

`git merge-tree --write-tree <branch> HEAD` was run against every `sweep/*-20261220` branch, at head `cff6d8509`, before this ledger commit. **All are clean (exit 0, no conflict).**

| branch | head | overlap with this lane |
|---|---|---|
| a5-sale-screen | e43ea2f1a | none |
| cache | 09ebe74ab | none |
| calendar | 46f560a5d | none |
| ehcvm-a | b95f77bdb | none |
| ehcvm-b | f78c80273 | none |
| ethiopia-2192 | 8104131fa | none |
| framework | 5f00a1cf1 | `transformations.py` (hunks at ~3617–6786, none in the plot-input transforms) |
| framework-g123 | 5569ab5b8 | `transformations.py` (same region) |
| labor-gate | 930989fb7 | `transformations.py` (`total_labor_days`, ~7317) |
| malawi-ethiopia | 0d47d3c40 | none (`docs/guide/country.md` only) |
| mwe-followup | 7b32c2e3f | none |
| nigeria-niger | 191d146ee | none |
| uganda-rulings | 044fd8dfb | `transformations.py` (the `nitrogen_kg` docstring `volume_as_mass` paragraph and `fertilizer_rate`'s; this lane's hunks avoid both) |
| uganda-u15 | 25cbe727c | `transformations.py` (the same docstring paragraph; `tlu`-area hunks) |

**Combined semantic check, first pass** (step `ip-combo`). This lane's head was merged in a throwaway clone with framework `5f00a1cf1`, uganda-rulings `044fd8dfb`, uganda-u15 `25cbe727c` and labor-gate `930989fb7`. Every merge was clean. The seed / nitrogen / fertilizer test files then gave **388 passed, 3 skipped, 0 failed**. The files were: this lane's file, `test_gh1190`, `test_1696`, `test_867`, `test_gh1159`, `test_gh1485`, `test_gh2122` and `test_gh1696_nutrient_coverage_warning`.

**Combined semantic check, all lanes** (step `ip-combo2`, at `328beb80a`). In a throwaway clone this lane's head was merged with ehcvm-a `b95f77bdb`, ehcvm-b `4f237bc19`, nigeria-niger `191d146ee`, framework `5f00a1cf1`, uganda-rulings `044fd8dfb`, uganda-u15 `25cbe727c`, labor-gate `930989fb7`, ethiopia-2192 `8104131fa`, malawi-ethiopia `0d47d3c40`, mwe-followup `33d80b4cf`, a5-sale-screen `e43ea2f1a`, cache `09ebe74ab` and calendar `2acbc5f4a`, in that order. **All 13 merged clean.** In the MERGED tree, every test file naming `seed_kg`, `nitrogen_kg` or `fertilizer_rate` was selected by grep, plus `tests/test_gh637_uganda_plot_inputs_season.py` (edited by uganda-rulings). That is 29 files: **976 passed, 13 skipped, 0 failed**. No branch touches `lsms_library/sampling.py`, whose private `_FrozenList` this lane imports.

## Review round 1 (PR #2223, review 336de829, 2026-12-21)

The review found the code correct on the corpus and asked for no code change;
it named one important text error (F1), four smaller items (F2-F5) and a set of
gaps. Each, with what was done. Code and tests: `774041f74`; text: `40f210712`
and the commit after it (the `fertilizer_rate` docstring and Nigeria in the
guide, which `40f210712` had left out).

| | finding | done |
|---|---|---|
| F1 | A `partial` plot is not always a lower bound: most of Uganda's seed omissions are crops grown with no seed | Measured independently (below). Guide, both docstrings, §4, §5, §6 and the PR body now say "a partial total is a lower bound only where an omitted line was an application", with Uganda's figures; Ethiopia stated as suggestive; Nigeria with the reviewer's bound. Residual drafted (carry the seed-use answer); not built |
| F2 | `nitrogen_kg`'s docstring defined `none` as "every line omitted"; a `none` plot can hold nil lines | Docstring: "omits a line and uses none, has no row (its other lines, if any, are nil)" |
| F3 | No test reads `households_partial` / `households_none` | `test_households_are_counted_once_however_many_plots_they_hold` (two partial plots in one household, two `none` households over three plots, and per wave) |
| F4a | A used line with a null plot-key level is counted used, though the transform's `groupby` drops it from every total | Fixed: such a line is out of scope and counted in a new field, `lines_unkeyed`, which completes the partition (`lines = used + nil + omitted + unkeyed`). 0 such lines in all 28 corpus results (`recmp`, below) |
| F4b | `seed_kg` excludes every Module H row from the record, but would sum one that had kilograms, so `plots_served` could differ from the rows | Fixed: an H row with kilograms is a used line. None has a quantity today (all 61,287 Malawi H seed rows, review) |
| F5 | "plots" includes household-grain keys | Guide and `_partial_plot_record` docstring: a "plot" is the transform's key (a household in Benin, Cote d'Ivoire, Guinea-Bissau, Senegal, Togo; `Farm-level` / `unknown_plot` keys count). Review count: 3,321 of 24,596 partial seed and 7,813 of 29,136 partial nitrogen "plots" are such keys |
| gaps | manure / compost not named; attrs-only not stated; nil lines not in the guide; `fertilizer_rate` drops the record; a join drops both records; Nigeria's non-input seed rows only in the ledger | All stated in the guide. Docstrings: organic and attrs-only in `nitrogen_kg`; nil lines in `_partial_plot_record`; `fertilizer_rate`'s own docstring now says it does not carry the record (third round-1 commit). Nigeria (at most 222 of 926 partial plots, review bound; about 2,600 "no seed" rows, `CONTENTS.org`) in the guide and the `seed_kg` docstring, and the residual |
| mutants | six of the reviewer's mutants survived | Each now caught by a named test (below), except one that round 1 made equivalent |

### Uganda: seed lines answered "No seed used" (F1, measured)

`scripts-ip/seeduse_uga.py`, node step `ip-r1-uga` (at `40e8da54c`; `plot_inputs`
is unchanged since `e45e21910`, whose cold-build pickle it reads). An
independent LINE-level join: each AGSEC4A / AGSEC4B row keyed as
`uganda.plot_inputs_for_wave` keys a served seed line, `(t, plot_id, season, j)`,
with `plot_id` from `uganda._plot_key` and `j` from `_crop_label_map()`; the
use answer is `a4aq3` (2011-12), `a4aq16` (2013-14, 2015-16), `s4aq16`
(2018-19, 2019-20), and the `4b` twins. The record is recomputed by `seed_kg`
on the served `plot_inputs`. The review joined at plot level; the two agree
(it: 7,337 partial, 9,904 of 14,091 joined `none`).

| wave | partial | of which only "No" lines | none | of which only "No" lines |
|---|---:|---:|---:|---:|
| 2011-12 | 2,335 | 1,789 | 2,961 | 2,146 |
| 2013-14 | 2,281 | 1,649 | 3,305 | 2,309 |
| 2015-16 | 2,272 | 1,726 | 3,185 | 2,410 |
| 2018-19 | 1,595 | 1,180 | 2,642 | 1,877 |
| 2019-20 | 1,712 | 993 | 2,002 | 1,163 |
| **total** | **10,195** | **7,337** | **14,095** | **9,905** |

Lines: 35,871 served seed lines with no quantity in those waves; 35,075 (97.8%)
answered No, 243 Yes, 552 other or blank, 1 unjoined. (Uganda's all-wave
`none` count is 33,555; 2009-10 and 2010-11 ask no quantity at all, §4.) So
7,337 / 24,596 = 29.8% of the corpus's partial seed plots omit nothing.

Not re-measured here, the review's: Nigeria at most 222 of 926 partial and
1,649 of 26,733 `none` seed plots are named only for `missing_quantity`;
Ethiopia's no-quantity seed lines are mostly tree crops (`pp_s4q13` = Yes;
1,063 of 1,536 mixed plots in 2013-14, 983 of 1,529 in 2015-16).

### Measurements at `774041f74`

- **Served frames and records** (`recmp_r1.py`, step `ip-r1-fin`): the head's
  `seed_kg` / `nitrogen_kg` on each of the 14 countries' cold-built
  `plot_inputs` (pickled from `e45e21910`) against the results pickled then:
  frames equal (exact), other attrs equal, and the record equal as JSON except
  the new `lines_unkeyed`, which is 0 in all 28; the partition holds and
  `plots_served` equals the rows in all 28.
- **Tests** (step `ip-r1-fin`): `test_partial_input_plots.py`,
  `test_gh1190_selected_farm_carrier.py`, `test_1696_dap_catchall_nitrogen.py`,
  data-free: 125 passed. The transform-surface suite (`tests1.sh`, 13 files,
  against the warm head-build root, step `ip-r1-ver` with the round-1 patch):
  973 passed, 9 skipped (warm-cache gates), 1 failed: the first draft of
  `test_a_zero_quantity_is_read_before_a_zero_share`, whose TSP line converted
  (a Kg line with share 0 sums to 0, so it is used, not nil). Rewritten on a
  unit with no factor before the commit; passes.
- **Mutants** (`mutants_r1.py`): the lane's 14, the reviewer's 16 and round 1's
  4, 34 in all: 33 caught. The survivor is the reviewer's "record groups NaN
  keys (`dropna=False`)", which round 1 made EQUIVALENT: null-keyed lines now
  leave scope before the groupby, so `dropna` has nothing to drop. Its
  behaviour is pinned instead by `test_a_line_with_a_null_plot_key_is_no_plots_line`
  (and the round-1 mutants "null-keyed lines kept in scope", "dropped from
  `lines`" and "`lines_unkeyed` reported as 0" are each caught there). The
  other five survivors of the review are caught: household counts
  (`test_households_are_counted_once...`), a zero-kilogram line not used
  (`test_a_zero_kilogram_line_that_converts_is_used`), `Applied` False
  overriding a used line (`test_applied_false_does_not_override...`), zero
  share read before zero quantity (`test_a_zero_quantity_is_read_before...`),
  another `Carrier_role` dropped (`test_another_carrier_role_is_a_seed_line`).
- **Hashes** (step `ip-r1-fin`, `hashprobe.py`): `774041f74` against
  `e45e21910` and against base `04325397a`, both: 0 of 559 tables, 0 of 2,345
  waves (30 `None` both sides), 0 of 45 `build_transforms_fingerprint`, 0 of 38
  `framework_imports_fingerprint`. The probe's positive control is this lane's
  (§ Hashes: a no-op in `food_kg_factors` moves 75 / 503 / 0 / 3, Ethiopia,
  GhanaLSS and Uganda); the round-1 edits are in the same three functions whose
  no-op moved nothing.
- **At `240152ae3`** (the third round-1 commit: docstrings, guide and ledger
  only), step `ip-r1-head`: data-free tests 125 passed; the 28 results
  identical as above; hashes against base `04325397a` 0 of 559 / 2,345 / 45 /
  38; the transform-surface suite (`tests1.sh`, 28 files, warm head-build
  root) 975 passed, 9 skipped (warm-cache gates), 0 failed.
- **Merge-tree** at `240152ae3` against every local and `origin/` sweep
  branch: clean except `sweep/followups-20261219` and
  `sweep/review-followups-20261219`, which conflict with base `04325397a`
  itself on five files this branch does not touch (`AGENTS.md`, two
  metrology docs, `Uganda/_/CONTENTS.org`, `tests/test_metrology_reader.py`).
  Clean against `sweep/uganda-rulings-20261220` (PR #2206, which edits the
  `fertilizer_rate` docstring too).

## §6 Open questions for the human

1. **Warning or attrs only?** This lane chose attrs only (§5, with numbers). The partial share is large (seed 10.1%, nitrogen 27.3% of served plots), but a warning would fire on nearly every call. For nitrogen, 97.3% of partial plots are already covered by `NutrientCoverageWarning`. *Blocks nothing; a warning can follow.*
2. **Should a `refused_organic` line make a plot "partial"?** This lane says yes: the ruling's "a fertilizer whose N share is unknown", and the plot's nitrogen total does omit the manure's nitrogen. The consequence is that most nitrogen `partial` plots are organic ones: 28,362 of 29,136 corpus-wide, and Côte d'Ivoire's base 236 partial households are almost all organic (494 organic lines against 27 no-factor lines). The per-reason lists let a user drop that class. If the maintainer reads "unknown" as excluding a share refused by policy (GH #867), the change is one line: take `refused_organic` out of scope. *Blocks nothing.*
3. **Seed lines that are not inputs: Uganda, Nigeria, possibly Ethiopia.** *[Revised in round 1.]* Uganda is the largest case and this lane missed it: 7,337 of its 10,195 partial seed plots (29.8% of the corpus's 24,596) and 9,905 of its 14,095 `none` seed plots omit only lines the household answered "No seed used" (round 1, below). Nigeria's 5,546 no-quantity seed rows include about 2,600 such answers; the reviewer bounds it at 222 of 926 partial and 1,649 of 26,733 `none` plots. Ethiopia's no-quantity seed lines are mostly tree crops (coffee, enset, chat, banana), suggestive of the same, not established. The record counts all of them as omissions and cannot see the answer. The fix belongs to `plot_inputs` (residual drafted below, "carry the seed-use answer"): with `Applied` False on those lines the record reads them as nil with no change here. *For the maintainer (reviewer's question):* G11 holds the release; is a disclosed over-count enough, or should the Uganda answer be wired first?
4. **Malawi fertilizer lines with `Applied == False` and a quantity** are summed by `nitrogen_kg` today. That is outside G11 and was not changed; it is noted for whoever owns Malawi inputs.

---

## Draft PR body

> **seed_kg / nitrogen_kg: count and name plots whose total omits a line (ruling G11)**
>
> Maintainer ruling G11 (2026-12-20, "Flag them, all countries"). `seed_kg` and `nitrogen_kg` drop every input line with no kilograms and serve the sum of the rest. They now report those plots in `attrs['seed_partial_plots']` and `attrs['nitrogen_partial_plots']`, always present:
> - lines in scope, partitioned into used, nil (`Applied` False, zero quantity, zero nitrogen share), omitted, and `lines_unkeyed` (a line with a null plot-key level, which the transform's `groupby` drops from every total; 0 such lines in all 28 corpus results). Omitted lines are split by reason: `refused_organic`, `no_share`, `missing_quantity`, `missing_unit`, `currency_unit`, `no_unit_factor`, read in the transform's own order;
> - plots and households `partial` (a total is served without the omitted lines) and `none` (no row), per wave;
> - every such plot named, by reason. A "plot" is the transform's own key: a household where a country has no plot level (Benin, Cote d'Ivoire, Guinea-Bissau, Senegal, Togo), and `Farm-level` / `unknown_plot` keys elsewhere. Such keys are 3,321 of the 24,596 partial seed "plots" and 7,813 of the 29,136 partial nitrogen ones (review count).
>
> **A partial total is a lower bound only where an omitted line was an application.** A seed line with no quantity can be a crop on which no seed was used. Uganda's `plot_inputs` keeps a seed line per roster crop and does not carry the seed-use answer (`a4aq3` / `a4aq16` / `s4aq16`, and the visit-B twins): in 2011-12 to 2019-20, 7,337 of its 10,195 partial seed plots (29.8% of the corpus's partial seed plots) and 9,905 of its 14,095 `none` seed plots omit only lines answered "No" (measured line by line; the review's plot-level join agrees, 7,337 and 9,904). Nigeria has the same, smaller (at most 222 of 926 partial plots); Ethiopia's no-quantity seed lines are mostly tree crops, which may be the same case (not established). The record reads `Applied` False as nil, so carrying the answer on `plot_inputs` corrects it with no change here: drafted as a residual, not done (it re-warms those countries).
>
> **Served frames are unchanged.** Measured cold on all 14 `plot_inputs` countries, base `04325397a` against `e45e21910` (round 1, below, re-checked every result at its head): frames are equal on values, index and dtypes, and attrs differ only by the new key. Corpus: 24,596 of 244,280 served seed plots (10.1%) and 29,136 of 106,750 nitrogen plots (27.3%) are partial. Only 774 nitrogen plots (0.7% of served) are partial for a mass reason; 97.3% of the partial nitrogen plots omit only organic (manure, compost: refused a share by policy, GH #867) or unkeyed-fertilizer lines, which `NutrientCoverageWarning` already names. No warning is added (ledger §5): the record is in `attrs` only, and a join of two results with different records (e.g. `seed_kg` with `nitrogen_kg`) drops both, by pandas' rule; `fertilizer_rate` does not carry it (residual).
>
> Côte d'Ivoire 2018-19: EHCVM-A's script reproduces its 115 / 402 exactly (it counts households with some lines at 350, from the base frame). This record names 100 / 398 partial and 1,003 / 1,166 no-row households after the decode, against 18 / 236 and 51 / 240 on base development. The ledger bridges the two definitions.
>
> Cache: 0 of 559 / 2,345 / 45 / 38 hashes move; a no-op in the three functions moves none. The positive control (a no-op in `food_kg_factors`) moves Ethiopia, GhanaLSS and Uganda, as documented. Cost: about 0.25–0.3 s per call on Uganda (measured; the other countries are in the ledger). The name lists are frozen, so pandas' attrs copy stays O(1).
>
> **Review round 1 (336de829) changed code, though the review asked for none.** It named two latent miscounts, both fixed in `774041f74`: a used line with a null plot key was counted used (it is now `lines_unkeyed`), and a Module H seed row with kilograms would have entered the total uncounted (it is now a used line; none has a quantity today). Neither moves a served value or a record in the corpus: on all 28 results the frames are equal and the record is equal but for `lines_unkeyed` = 0; 0 of 559 / 2,345 / 45 / 38 hashes.
>
> Two existing tests compared `attrs` exactly against the pre-ruling set. Each now sets the new key aside and checks it separately (`test_gh1190_selected_farm_carrier.py`, `test_1696_dap_catchall_nitrogen.py`).
>
> Refs #1235, refs #2205, refs #1696 (item 2: a numerator that sums only known mass). The same pattern in `harvest_kg`, `yield_kg`, `fertilizer_rate`, `total_labor_days`, `farm_size` and `gross_crop_revenue` is drafted as one residual issue (ledger).
>
> Ledger: `.coder/ledger/sweep-input-partial-20261220.md`.
>
> 🤖 Generated with [Claude Code](https://claude.com/claude-code)

## Draft residual issue

> **Other per-plot / per-household sums omit lines with no value, unflagged (follow-up to ruling G11)**
>
> Ruling G11 (2026-12-20) made `seed_kg` and `nitrogen_kg` count and name, in `attrs`, the plots whose total omits a line with no kilograms. The same pattern — drop the NaN line, then `groupby().sum()` — serves a lower bound with no flag in:
>
> | function | where it drops | what is lost | existing disclosure |
> |---|---|---|---|
> | `harvest_kg` | `out.replace(0, np.nan).dropna()` before the `(t, i, plot_id, j)` sum | a harvest row with no kg factor (the crop ladder's `none`) | `kg_factor_sources` counts rows by rung, not plots |
> | `yield_kg` | sums `harvest_kg` per land key, `groupby(...).sum()` skips NaN | inherits `harvest_kg`'s partial numerators | carries `harvest_kg`'s rung counts (`_KG_DISCLOSURE_ATTRS`) and warns `PlotGrainMismatchWarning` on unjoined waves; nothing per plot |
> | `fertilizer_rate` | numerator is `nitrogen_kg`; the merge drops `nitrogen_partial_plots` | the G11 record itself (only `nitrogen_assumed_share` is re-attached) | GH #1696 item 2 asks exactly this |
> | `total_labor_days` | via `_labor_days_by_source`: `pd.DataFrame({'_days': days}).dropna()` then sum | a labour line with no person-days | none found (no attrs, no warning; labor-gate lane edits this area) |
> | `farm_size` | `_Area > 0` filter, then sum | a plot with no area | none found (no attrs, no warning) |
> | `gross_crop_revenue` | `sum(min_count=1)` | a crop row with no value | none found (no attrs, no warning) |
> | `tlu` | `.dropna()` then sum | a species with no TLU factor | `tlu_species_coverage` + `TLUCoverageWarning`, label level only |
>
> Proposal: one shared helper on the `_partial_plot_record` pattern (scope, nil, reasons, partial / none, names). Carry `nitrogen_partial_plots` through `fertilizer_rate`. Each function is its own cache-free read-path change. Refs #1696.

## Draft residual issue 2: carry Uganda's seed-use answer as `Applied` (ruled 2026-12-21: "ship disclosed; wire it next")

**Status:** draft for the coordinator; not filed.  First drafted in round 1
(PR #2223 review F1); rechecked 2026-12-21 against development `094e4e68c`
and the open branches.  What the recheck found:

- Still current: no ref wires the answer.  `uganda.plot_inputs_for_wave`
  (`uganda.py:3035` on development) reads no seed-use column on development,
  `sweep/uganda-rulings-20261220` (PR #2206), `sweep/nigeria-niger-20261220` or
  `sweep/malawi-ethiopia-20261220`; Uganda's `plot_inputs` scheme declares no
  `Applied`.
- `Applied` on `plot_inputs` is declared by exactly Burkina Faso, Ethiopia,
  Malawi, Mali and Niger on development (Malawi's form: `type: bool`,
  `optional: true`).  There is no canonical `Columns: plot_inputs: Applied`.
- The record reads `Applied` False as nil (`not_applied`) only on the PR #2223
  branch: the follow-up depends on #2223 merging (neither #2223 nor #2206 is in
  development yet).
- New since round 1: PR #2206 (U4, `b0abb9dda` / `64efbf216`) drops 61
  repeated 2018-19 visit-B seed rows, so the figures below (measured at
  `40e8da54c`, base `04325397a`) must be re-measured on a base carrying both
  PRs.
- New since round 1: GH #872 (closed) is prior art.  `uganda.py:2676-2700`
  records that the seed-use question is crop-level (10-12% of plots disagree
  across crop rows), and that 2010-11's AGSEC4A has no `a4aq3`.
- New since round 1: `Nigeria/_/CONTENTS.org:3505-3517` says a residual on
  whether the no-quantity seed rows belong in `plot_inputs` was "drafted"
  2026-10-19.  I found no filed issue for it (searched `s11eq3`,
  `seed_rows_for_wave`, `5,546`), so Nigeria is offered as an optional second
  part below rather than left to that draft.

> **Uganda `plot_inputs`: carry the seed-use answer on each seed line as `Applied`**
>
> Follow-up to ruling G11 / PR #2223 (ruled 2026-12-21: "ship disclosed; wire it next").
>
> **What is wrong.** From 2011-12 on, `uganda.plot_inputs_for_wave` keeps a seed line for every crop on the AGSEC4A / AGSEC4B roster. It does not read the seed-use question, "Did you use any seed or seedlings for this crop?" ({1 Yes, 2 No}):
> - 2011-12: `a4aq3`;
> - 2013-14 and 2015-16: `a4aq16`;
> - 2018-19 and 2019-20: `s4aq16`;
> - visit B: `a4bq3` / `a4bq16` / `s4bq16`.
>
> So a crop grown with no seed is served as a seed line with no quantity. `seed_kg`'s G11 record (`attrs['seed_partial_plots']`) then counts it as an omitted line (`missing_quantity`), and calls its plot `partial` or `none`. The answer is crop-level, so it belongs on the seed row (the GH #872 note in `uganda.py`, which un-wired the same column from `crop_production.intercropped`). It rides in `Applied`, as Malawi's per-row answer does. It is not a use-answer row: the GH #1118 `?`-label convention is for a question asked once per plot about a group of inputs.
>
> **Measured** (2011-12 to 2019-20; each AGSEC4A / 4B row keyed as the wave script keys a served seed line, `(t, plot_id, season, j)`; at `40e8da54c`, before PR #2206):
> - Of 35,871 served seed lines with no quantity, 35,075 (97.8%) are answered No, 243 Yes, 552 other or blank, and 1 unjoined.
> - Partial seed plots: 10,195, of which 7,337 omit only lines answered No.
> - `none` seed plots: 14,095, of which 9,905 omit only lines answered No.
> - By wave (partial / only-No; none / only-No):
>   - 2011-12: 2,335 / 1,789; 2,961 / 2,146.
>   - 2013-14: 2,281 / 1,649; 3,305 / 2,309.
>   - 2015-16: 2,272 / 1,726; 3,185 / 2,410.
>   - 2018-19: 1,595 / 1,180; 2,642 / 1,877.
>   - 2019-20: 1,712 / 993; 2,002 / 1,163.
>
> 2009-10 and 2010-11 are out of scope: they record no seed quantity (`Uganda/_/CONTENTS.org`; their 19,460 `none` plots stay), and 2010-11's AGSEC4A has no seed-use column.
>
> **Fix.**
> - Read the answer per seed line in `plot_inputs_for_wave` and serve it as `Applied`: No → False, Yes → True, anything else → NA.
> - Non-seed rows get NA.
> - Declare `Applied: {type: bool, optional: true}` in `Uganda/_/data_scheme.yml`, as Malawi does.
> - Keep the "No" rows. No `Quantity`, `Seed_kg` or row count moves. `plot_inputs` gains one column.
> - Dropping the "No" rows instead would change the grain. That would need its own ruling.
>
> **Optional second part, Nigeria** (same pattern, its own commit):
> - W1-W3 `s11eq3` = No is 847 / 840 / 934 raw rows, about 2,600 of the 5,546 served no-quantity seed rows (`Nigeria/_/CONTENTS.org`, "The 5,546 no-quantity rows are not inputs at all"). That is at most 222 of Nigeria's 926 partial seed plots.
> - W4/W5's 1,088 / 492 no-quantity rows are tree crops whose planting quantity the questionnaire does not ask. They have no No answer and stay counted.
> - Ethiopia is not in scope. Its no-quantity seed lines are mostly tree crops (`pp_s4q13` Yes on 1,063 of 1,536 mixed plots in 2013-14, 983 of 1,529 in 2015-16). No direct seed-use question has been found there, so it needs its own reading.
>
> **Acceptance.**
> - On a base carrying PRs #2223 and #2206, `seed_kg(...).attrs['seed_partial_plots']` moves those lines from `lines_omitted['missing_quantity']` to `lines_nil['not_applied']`.
> - Uganda's partial and `none` seed-plot counts fall by the plots that omit only No lines (7,337 and 9,905 at `40e8da54c`; re-measured).
> - The 243 Yes lines and the 552 unanswered lines stay omitted.
> - Served `Seed_kg` is frame-equal.
> - Every other Uganda table is frame-equal.
> - A test is added per wave family: the column names, and a No line read as nil.
> - A mutant that reads the answer at plot grain is caught.
>
> **Cost.** `plot_inputs_for_wave` and the per-wave colmaps live in `uganda.py`, a country module, so every Uganda table and wave hash moves. That is a Uganda cold re-warm. `data_scheme.yml` is hashed too, but it is in the same set. Nigeria's part re-warms Nigeria. No other country moves.

## Draft line for `CotedIvoire/_/CONTENTS.org` (EHCVM-A owns the file)

This goes after "…their =seed_kg= is now the sum of the lines that remain, a
lower bound." in the 350 entry:

> Since ruling G11 both transforms name them: in 2018-19 =attrs['seed_partial_plots']= lists 100 partial households (99 for a 350 line, all within the 115; the other 16 of the 115 now have no row, their remaining seed lines having no kilograms, mostly =Charrette=) and 1,003 with no row, and =attrs['nitrogen_partial_plots']= 398 and 1,166, against 18 / 51 and 236 / 240 on base development (organic lines are =refused_organic= whatever their quantity, and =Phosphate= has share 0.0).

---

### Phase 3 — verification

- `_partial_plot_record`: OK (anchored on §5). It reads the transform's own dropped series and recomputes no factor or share, so it is not a reinvention of `_kg_factor_series_with_declared` or `_nitrogen_shares`.
- `PARTIAL_INPUT_REASONS`: OK (§2). `currency_unit` and `missing_unit` keep the food ladder's spelling, and the two share reasons are `_warn_nitrogen_coverage`'s two halves.
- `_json_key`: OK (§3, JSON-safe attrs).
- `nitrogen_kg` / `seed_kg` attrs additions: OK (§3, served frames unchanged, measured).
- No CONTRADICTION found.
