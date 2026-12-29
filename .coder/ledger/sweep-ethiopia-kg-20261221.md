# Prior-Art Ledger — sweep-ethiopia-kg-20261221 (GH #2124, GH #2194)

> Per-task ledger (copy of `TEMPLATE.md`). Inherits `STANDING.md`; cites
> `CLAUDE.md`, `lsms_library/data_info.yml` and `Ethiopia/_/CONTENTS.org`
> rather than re-copying them. Lane: "Sue (Ethiopia crop-kg owner)". Branch
> `sweep/ethiopia-kg-20261221`, base GitHub development `2772e8a67` (includes
> #2199 and #2198).

**Search tier used:** ripgrep+git floor. The gitnexus MCP server did not
connect (`CONNECTION_CLOSED`); `rg` call-site sweeps stand in for
`gitnexus_impact`, and `git diff --stat` plus the tests for
`gitnexus_detect_changes`.

## §1 Task, restated

Two Ethiopia `crop_production` items, both raised to the next release by the
maintainer (2026-12-21):

- **#2124.** ESS section 9 asks, beside the native harvest quantity and unit, the
  field team's estimate of that harvest in kilograms: `ph_s9q05` in W2/W3
  (`sect9_ph_w2/w3.dta`, Q5, beside `ph_s9q04_a` / `ph_s9q04_b`) and `s9q06` in
  W4/W5 (`sect9_ph_w4/w5.dta`, Q6, beside `s9q05a` / `s9q05b`). Serve it on the
  same production observation (`production_obs`, the #1461 repeat rule) beside
  `Quantity`, `u` and the kg factor `harvest_kg` applies, with the wave and the
  source question visible. It never enters `Quantity_kg` or any kilogram rung.
- **#2194.** In W2 (2013-14), section 9 carries `ph_s9q04_b_cf`, "Conversion
  factor unit code (for merging with Crop_CF_Wave2)". It is recorded on 22,224
  §9 lines, not only on Other (Specify) harvests: 2,853 of the 4,321 positive
  Other harvests carry it, and so do 19,371 lines in other units (measured,
  §6). On an Other harvest it names the unit the write-in describes. Preserve
  the code with its label, and offer the
  candidate national Crop_CF factor where (original crop code, that unit code)
  matches a positive factor under the shipped-factor screen, with provenance.
  The reported unit and quantity stay; the candidate factor enters no ladder
  without a ruling; missing keys stay missing; a sale keeps its own unit. Check
  the other waves for an analogous code.

## §2 Existing machinery (this task's area)

| symbol | path | what it does | tested? | reuse / extend / new |
|---|---|---|---|---|
| `crop_production_for_wave` | `Ethiopia/_/ethiopia.py` | one wave's `crop_production` from §9 (+§4, §11, §12): repeat rule, `production_obs`, `u` decode, sale attachment, filters | `tests/test_ethiopia_crop_production_*.py` (synthetic builder pattern in `..._observations.py`) | extend: carry the §9 estimate and the W2 auxiliary code |
| `_clean_unit_label` | `Ethiopia/_/ethiopia.py` | §9/§11 unit label -> canonical `u` (prefix strip, mojibake, sizes, synonyms incl. W2 `Kurbet` -> Quintal) | via the crop tests | reuse for the auxiliary label |
| `_crop_cf_table`, `crop_conversion_factors`, `CROP_CF_FILES` | `Ethiopia/_/ethiopia.py` | read the WB Crop_CF files, decode crop and unit, national or regional factor; analyst-callable, never stored (GH #852) | `tests/test_ethiopia_shipped_factors.py` | reuse for the #2194 candidate |
| `_eth_crop_label_map_for_wave` | `Ethiopia/_/ethiopia.py` | wave-specific crop decode (GH #1252: W2 codes 9, 19 mean ROMAN, CACTUS) | `test_ethiopia_crop_codes_1252_wave_meaning.py` | reuse |
| `harvest_kg_factors` / `harvest_kg` | `lsms_library/transformations.py` | the kg ladder: `survey_kg` (`Quantity_kg`), reported, shipped, metric, inferred | `tests/test_harvest_kg*.py`, `test_ethiopia_shipped_factors.py` | unchanged; the new columns must not reach it |
| `_screen_reported_factors` | `lsms_library/transformations.py` | the factor screen (kg unit within tolerance of 1; above `KG_FACTOR_MAX`; year-like), also applied to the shipped layer against the row's unit | harvest-kg tests | reuse for the #2194 candidate |
| `quantity_audit._SCREENED_COLUMNS` / `_NEAR_ZERO_COLUMNS`, `audit_quantities` | `lsms_library/quantity_audit.py` | Site Q, both tails, on `crop_production` `Quantity`, `Quantity_kg`, sales | `tests/test_quantity_audit*.py` | measured for the estimate; registry unchanged unless ruled (§6) |
| `Columns: crop_production` | `lsms_library/data_info.yml` | `Quantity_kg` (enters the ladder first), `KgFactor` ("REPORTED, NEVER CONSTRUCTED ... NOR A SHIPPED CONVERSION TABLE"), `cycle_area_native` (served as recorded, no Site Q) | `tests/test_schema_consistency.py` | extend with the new optional columns |

## §3 Definitions & conventions in force

- `Quantity_kg` is "Harvest kilograms for this line"; `harvest_kg` reads it
  first (`KgFactorSource == 'survey_kg'`, ruling @ligon 2026-11-04, GH #1436)
  (`data_info.yml`, `Columns: crop_production: Quantity_kg`). So a column the
  ladder must not read cannot be `Quantity_kg`.
- A shipped conversion table is applied at read time and never written to
  `crop_production` (`data_info.yml` `KgFactor` note; `Ethiopia/_/data_scheme.yml`
  `crop_production` comment: "baking them in would hide the de-duplication rule
  and the national-vs-region decision inside a parquet"; CONTENTS "Crop-side WB
  conversion factors", GH #852).
- `production_obs`: `reported:crop_code:<n>` in W1-W3, `reported:crop_id:<n>` in
  W4/W5; Farm-level sale rows `reported:<s11|s12>:<holder>:<code>` (GH #1457);
  W1 §12 Q3 rows `reported:s12:...` (GH #1570) (CONTENTS "production_obs and §9
  repeat records (GH #1461, 2026-11-04)").
- Quintal is 100 kg (`categorical_mapping/u.org`, GH #931).

## §4 Invariants & assumptions — and the idiosyncrasy behind each

- *#2124.* The estimate question is renumbered: W2/W3 Q5 `ph_s9q05`, W4/W5 Q6
  `s9q06`, whose label keeps the W2/W3 wording ("GIVEN IN Q4"); W3's label omits
  the unit; the W4 form conditions it on a nonstandard Q5 unit. W1 has no such
  field: its §9 asks the harvest directly in kilos (`ph_s9q12_a`). None carries a
  value label (CONTENTS 2026-12-18 entry, GH #2124).
- *#2124.* `sect9_ph_w2` ships 605 whole-record repeats, dropped before anything
  is projected (GH #1461); W4/W5 keep two `crop_id` lines of one code as two
  lines. A Farm-level sale row and a W1 §12 Q3 row are not §9 lines and have no
  §9 estimate.
- *#2194.* `ph_s9q04_b_cf`'s 30 code-label pairs equal `Crop_CF_Wave2.unit_cd`
  (CONTENTS 2026-11-10, GH #824 note); `ph_s9q04_b_other` is a 40-character
  write-in (not served). Outside Other it restates the harvest unit (19,368 of
  19,371 lines agree after `_clean_unit_label`); the 3 that do not are lines
  whose harvest unit code has no value label (`u` served `Unknown`): two with
  code 30 carry 117 KUBAYA/CUP (write-in "KUBAYA"), one with code 20 carries
  an unlabelled 20. No other wave and no other section carries such a code
  (inventory of all 79 `*_pp_*` / `*_ph_*` files of W1-W5: no `_cf` or
  conversion variable; W3-W5 §9 carry only the write-ins `ph_s9qo4_b_other`,
  `s9q05b_os`). W2's crop codes 9 and 19 mean ROMAN and CACTUS (GH
  #1252), so the crop join is on W2's own codes. KALE and SPINACH fold onto
  Leafy Greens (GH #2133), which is why the join is on the original code.
- Editing `ethiopia.py`, a wave script or `data_scheme.yml` re-warms every
  Ethiopia table (CONTENTS, GH #1461 cache note).

## §5 Reuse decision

| quantity | decision | reason |
|---|---|---|
| §9 kg estimate | new optional column(s) on `crop_production` | at the §9 line grain; `Quantity_kg` would enter the ladder (§3) |
| W2 auxiliary unit code and label | new optional columns, reported | a survey field on the §9 record |
| candidate Crop_CF factor | reuse `_crop_cf_table` + `_screen_reported_factors`, at read time | a shipped factor is never stored (§3) |

## §6 Open questions for the human

Measured at base `2772e8a67`, cold, private root (node job 43595150, steps
`ekg-raw2`, `ekg-q0`, `ekg-sq0`; scripts and JSON under
`sue-compute/scripts-ekg/`). The #2124 and #2194 counts reproduce exactly.

**#2124, base table** (§9 after the #1461 repeat rule; "both in kg" = native
unit Kg with both positive):

| wave | variable | §9 lines | Q>0 | estimate>0 on Q>0 | 0 on Q>0 | blank on Q>0 | both in kg | equal | differ >2x | quintal pairs | quintal >2x at 100 kg |
|---|---|---|---|---|---|---|---|---|---|---|---|
| 2013-14 | `ph_s9q05` | 29,575 (605 repeats dropped) | 26,147 | 26,132 | 4 | 11 | 9,147 | 8,773 | 272 | 5,067 | 275 |
| 2015-16 | `ph_s9q05` | 30,322 | 25,924 | 25,747 | 49 | 128 | 3,746 | 3,746 | 0 | 3,951 | 210 |
| 2018-19 | `s9q06` | 16,205 | 14,102 | 14,016 | 80 | 0 | 2,580 | 2,555 | 18 | 2,896 | 160 |
| 2021-22 | `s9q06` | 13,772 | 11,622 | 11,576 | 6 | 40 | 3,231 | 3,231 | 0 | 2,058 | 0 |

Quintal: 645 of 13,972, the issue's figure. The 2026-12-18 CONTENTS entry
counted 642 of 13,969 on raw codes 2/3; the difference is three W2 lines with
unit code 6 `KURBET`, which `_clean_unit_label` serves as `Quintal` ("ESS W2
alias"), all three off by more than 2x (estimates 30, 30 and 28 kg on 6, 1 and
1 units). Every served §9 row joins its §9 line on `(t, plot_id,
production_obs)` (26,521 / 26,003 / 14,270 / 11,897). Two W5 lines carry a
positive estimate and nothing else (no quantity, unit or sale), so the
empty-row filter drops them at base and they stay dropped (adding them would
change the served rows). No estimate carries a value label; W1's §9 has no
such field (`ph_s9q12_a` is the harvest in kilos).

**Q1 (#2124): columns or a companion table.** One estimate per §9 line, and a
served §9 row is exactly one §9 line, so the grain matches and the cost is two
optional columns (`Quantity_kg_estimate`, float, as recorded;
`Quantity_kg_estimate_source`, `sect9_ph_wN.dta:<variable>`). Columns, per the
brief. Not a ruling. "The factor applied" is read-time (`harvest_kg_factors`,
which depends on the caller's `shipped_factors=`), so no stored column can
carry it: a read-time receipt, `ethiopia.kg_estimate_receipt(cp, **kwargs)`,
puts the estimate beside `Quantity`, `u`, `kg_per_unit`, `KgFactorSource` and
the kilograms `harvest_kg` would serve, keyed to the served rows.

**Q2 (#2124): should Site Q screen the estimate?** Not screened in this branch
(no warning or lever moves) until ruled. If screened in both tails on the
usual ladder, measured at base:

| | 2013-14 | 2015-16 | 2018-19 | 2021-22 |
|---|---|---|---|---|
| upper tail rows named | 7 | 7 | 34 | 1 |
| lower tail rows named | 0 | 1 | 9 | 3 |
| Site Q already fires on this wave at base | yes (Quantity 2, Quantity_sold 2) | yes (Quantity 5, Sale_price 1) | yes (Quantity 3) | no |

So screening names 62 rows and makes 2021-22 newly raise under
`LSMS_QUANTITY_STRICT=1` (W1 has no estimate; W2-W4 already raise). Largest:
2018-19 mango, 11,740,000 kg on a quintal harvest (ratio 23,480 to its cell);
lower tail 2018-19 sorghum 5e-8 kg. Caveat: the cells are the generic
`(t, u, j)` ladder, so a kilogram estimate is judged against other kilogram
estimates of harvests reported in the same native unit and crop, not against
`Quantity`. Options: (a) not screened, served as recorded like
`cycle_area_native`; (b) screened in both tails (`_SCREENED_COLUMNS` and
`_NEAR_ZERO_COLUMNS`, one line each, plus a test). **Recommendation: (b).** The
estimate is offered as an alternative kilogram weight, `Quantity_kg` is
screened for exactly that reason, and Site Q never changes a value. Cost of
(b): 62 more rows named on an Ethiopia read; 2021-22 newly raises under the
lever; no served value moves. Cost of (a): an 11.7-million-kg estimate is
served with no signal.

**Q3 (#2194): where the candidate Crop_CF factor lives.** Every option needs
the same read-time join (`_crop_cf_table('2013-14')`, national `mean_cf_nat`,
keyed on the original crop code from `production_obs` and the auxiliary code,
screened by `_screen_reported_factors` against the auxiliary unit); only
storage differs. (a) A read-time analyst function keyed to the served rows,
never stored; (b) a stored optional column; (c) a keyed companion table.
**Recommendation: (a)**, the #852 convention in force ("never written to this
table": a stored factor bakes the national-versus-region choice into a
parquet). Cost of (a): the factor is one call away, not on the frame. (b) costs
a stored constructed column against that convention; (c) costs a new table
(registration, `data_scheme.yml`, index declaration) for 2,853 rows.

**Q4 (#2194): serve the code on every line or only on Other.** Measured:
22,224 W2 lines carry it, 2,853 of them positive Other harvests. Branch default:
**every line as recorded** (`Unit_cf_code`, int; `Unit_cf`, its value label as
recorded), because it is a survey field and on the 3 `Unknown` lines it is the
only unit statement. The candidate function covers rows whose reported unit is
Other (Specify), the issue's scope. Not a ruling unless you want Other only.

**Observation O1 (not for this release).** Niger 2011-12 and Niger/Mali
2021-22 serve a field team's "estimation ... en kg" as `Quantity_kg`, which
`harvest_kg` reads first (`survey_kg`, GH #1436). #2124 forbids that for
Ethiopia's analogous question. Whether the two should be aligned is a
cross-country question.

**Observation O2.** `KURBET` (W2 code 6) is served as `Quintal`; its three
lines' estimates say about 30 kg a unit. Changing `u` changes served values,
so it is a residual, not part of this lane.

### Rulings (maintainer, relayed by the coordinator, 2026-12-21)

- **Q2: (b).** Site Q screens `Quantity_kg_estimate` in both tails; it names and
  changes no value. Done in the #2124 commit: one entry in each of
  `_SCREENED_COLUMNS` and `_NEAR_ZERO_COLUMNS` (`crop_production`), and
  `test_site_q_screens_the_estimate_in_both_tails` replaces the pin. The relay
  says "2018-19 newly raises" under `LSMS_QUANTITY_STRICT`. Measured at base
  (`ekg-sq0`), 2018-19 already raises, on three `Quantity` rows, and 2021-22 is
  the wave Site Q was silent on (above). The head measurement settles it and is
  what CONTENTS and the PR body state; the discrepancy goes back to the
  coordinator.
- **Q3: (a).** A read-time analyst function only, never stored, under the #852
  convention, named in its docstring. CONTENTS gives 2,853 / median 1.14 / 2,044
  within 2x / 235 off by 10x or more, with the date measured.
- **Q4:** as proposed (the code on every W2 line, as recorded).
- **O1** (Niger/Mali `survey_kg` against #2124's rule for Ethiopia) and **O2**
  (`KURBET`, three W2 lines served as `Quintal`): drafted as residuals, not built.

## §7 Done: what landed, and what it measured

Commits: `a8f351ae2` (#2124, with the Site Q ruling), `fd5515e96` (#2194),
`e3fdd3fc2` (#2194 test correction: a surviving mutant). Node job 43595150,
private roots, scripts and JSON under `sue-compute/scripts-ekg/`.

**Frame equality, cold, base `2772e8a67` vs head `fd5515e96`** (`build_all.py`
every Ethiopia table, `cmp_all.py`, `out/cmp_fin.json`; the #2124 head alone
gave the same, `out/cmp_h24.json`):

- 23 tables frame-equal;
- `crop_production` equal on every base column, the same 98,350 rows, with
  the four new columns added last;
- `harvest_kg` and `harvest_kg_factors` frame-equal, bare and with
  `crop_conversion_factors()`;
- no warning class appears or disappears;
- 0 in-tree parquets.

**Site Q, measured at head** (`meas_strict.py`, `out/ekg-fin/strict.json`).
`Quantity_kg_estimate` reports, high / low: 2013-14 7 / 0, 2015-16 7 / 1,
2018-19 34 / 9, 2021-22 1 / 3, which is 62 rows, as forecast at base. Every
other report is unchanged from base. Direct `crop_production(waves=[w])` with
`LSMS_QUANTITY_STRICT=1`:

| wave | base | head |
|---|---|---|
| 2011-12 to 2018-19 | raises (`Quantity`) | raises (`Quantity`) |
| 2021-22 | ok | raises (`Quantity_kg_estimate`) |

The coordinator confirmed that 2021-22 is the wave the ruling meant (relay
error, 2026-12-21).

**Hashes** (`hashprobe.py`/`hashcmp.py`, base `out/hp0.json` vs head
`out/hpf.json`):

- 25 of 559 `_table_cache_hash`, 125 of 2,345 `Wave._input_hash` (30 `None`
  on both sides) and 1 of 38 `framework_imports_fingerprint`, all Ethiopia;
- 0 of 45 `build_transforms_fingerprint`.

The positive control is that Ethiopia moves. No other country moves, so the
`quantity_audit.py` registry entries and the `data_info.yml` notes move
nothing.

**Tests**, all on the node, `--dist=loadfile`, BLAS pinned:

- `test_gh2124` and `test_gh2194` together: 49 passed (synthetic plus
  `requires_s3`; the issues' counts are pinned from the served table);
- every Ethiopia test file (75 files): 1,096 passed, 1 skipped (`-n 4`);
- the Site Q, crop-kg and schema files (quantity_screen, crop_survey_kg,
  mali/niger sold-kg, burkina 2021 crop-kg, gh1960, gh1482/1485,
  schema_consistency, declared_spellings, build_transform_hash,
  crop_kg_factor), `not requires_s3`: 574 passed;
- after the correction commit, `test_gh2194` synthetic: 18 passed.

**Mutants** (`mutants.py`): 16 mutants, all caught (`out/mutall.json`,
`out/mutfix.json`).

- #2124 (8): estimate served as `Quantity_kg`; source on every line; Farm-level
  rows not padded; receipt drops the kwargs; estimate read before the repeat
  rule; W4 names the native quantity; each Site Q tail unregistered.
- #2194 (8): screen judged against the reported unit; regional rows read; crop
  key not from `production_obs`; unlabelled code given a made-up label; labels
  not repeat-masked; label agreement not checked; a missing code flagged a
  candidate; W2 names the reported unit.
- "Missing code flagged a candidate" first SURVIVED. Under pandas 3 it is
  observably equivalent unless the table holds a row with no unit code, and
  pandas merges a missing key onto a missing key. `e3fdd3fc2` adds that
  test.

**Merge-tree** (`mtree.sh`, `mt2.sh`, in a step clone of the mirror):

- clean against `development` and every `sweep/*` branch except three;
- `sweep/framework-20261220` merges cleanly with base and conflicts with head
  only in Ethiopia `CONTENTS.org`, where both append a dated entry (theirs is
  2026-12-20, GH #2057). Keep both;
- `sweep/followups-20261219` and `sweep/review-followups-20261219` already
  conflict with base `2772e8a67` (AGENTS.md, metrology docs, Uganda
  CONTENTS). They are not this lane's.

## §8 Drafts (nothing posted)

**Close comment, #2124.** Resolved by the `sweep/ethiopia-kg-20261221` PR
(`a8f351ae2`).

- `crop_production` serves `Quantity_kg_estimate` (`ph_s9q05` in W2/W3,
  `s9q06` in W4/W5, as recorded) and `Quantity_kg_estimate_source` on every
  W2-W5 section 9 row, keyed to `production_obs` after the #1461 repeat rule.
  Both are NA in W1 and on rows that are not section 9 lines.
- It is never `Quantity_kg` and no kilogram rung reads it.
  `ethiopia.kg_estimate_receipt` sets it beside `Quantity`, `u`, the factor
  `harvest_kg` resolves and the kilograms that factor gives.
- Site Q screens it in both tails (ruling 2026-12-21), naming 62 rows. Under
  `LSMS_QUANTITY_STRICT=1` a 2021-22 call now raises.
- The issue's counts reproduce, including the 645 quintal discrepancies. The
  2026-12-18 count of 642 omitted three `KURBET` lines served as `Quintal`.
- Every Ethiopia table is frame-equal to base on its existing columns.
- Follow-ups: the KURBET residual and the cross-country estimate convention
  (drafts below).

**Close comment, #2194.** Resolved by the same PR (`fd5515e96`,
`e3fdd3fc2`).

- 2013-14 serves `ph_s9q04_b_cf` as recorded, `Unit_cf_code` with its label
  `Unit_cf`, on all 22,224 lines that record it. `u`, `Quantity` and the sale
  are unchanged.
- `ethiopia.crop_cf_candidates` offers the national Crop_CF factor for
  (original crop code, auxiliary code) on W2 Other harvests, at read time and
  never stored (ruling 2026-12-21, the #852 convention). It is screened
  against the auxiliary unit, with a status for every row it does not offer
  and `Source` provenance, and it is compared with the field estimate.
- The issue's counts reproduce, measured 2026-12-21: 4,321 / 2,853 / median
  1.14 / 2,044 within 2x / 235 off by 10x or more.
- No other wave or section carries an analogous code.
- The candidate enters no ladder; using it as a weight would need its own
  ruling.

**Residual issue draft A: "Ethiopia W2: `KURBET` (unit code 6) is served as
`Quintal`".**

- `_clean_unit_label` folds `Kurbet` onto `Quintal` ("ESS W2 alias of
  Kuintal/Quintal"). Three W2 section 9 lines carry it: Pumpkins 6 units,
  Coffee 1 unit, Barley 1 unit.
- Their field kilogram estimates (#2124) are 30, 30 and 28 kg, which is 5,
  30 and 28 kg a unit, not 100.
- None of the three carries an auxiliary code (`ph_s9q04_b_cf`, #2194), and
  `Crop_CF_Wave2` has no unit code 6 (its codes are 1-5, 7-12, 20, 29 and
  101-152; measured 2026-12-21, step `ekg-kurb`).
- Check the W2 questionnaire's unit list and whether any CSA document names a
  kurbet. Changing `u` changes served values and the shipped-factor and
  inferred ladders for those rows.
- Recommendation: serve `Kurbet` as its own label unless a document equates
  it with a quintal.

**Residual issue draft B: "Field kilogram estimates: served as `Quantity_kg`
in Niger/Mali, beside it in Ethiopia".**

- Niger 2011-12 and Niger/Mali 2021-22 serve the field team's "estimation
  ... en kg" as `Quantity_kg`, which `harvest_kg` reads first (`survey_kg`,
  #1436).
- #2124 rules that Ethiopia's analogous question is never `Quantity_kg` and
  serves it as `Quantity_kg_estimate`.
- The two conventions now differ across countries for the same kind of
  question. Decide whether to move Niger/Mali to `Quantity_kg_estimate` (this
  moves served kilograms and the `survey_kg` rung there), or to record why
  their question differs.
- Measure first: rows, kilograms, and the `survey_kg` share per wave.

## §9 Review follow-ups at the final head `816980149`

- **Site Q scope row.** `816980149` adds `crop_production.Quantity_kg_estimate`,
  both tails, to the `CLAUDE.md`/`AGENTS.md` Site Q scope row (the #1960
  precedent). The module docstring lists no per-column scope. The #2194
  CONTENTS entry now gives the measured hash counts.
- **Hashes.** `fd5515e96` to `816980149`: 0 of 559 / 2,345 / 45 / 38.
  Base to `816980149`: 25 / 125 / 0 / 1, all Ethiopia (`out/hpz.json`).
- **Tests at `816980149`, no overlay:**
  - `test_gh2124` + `test_gh2194` in full: 50 passed;
  - `test_failure_is_not_absence` + both `test_gh1281` files in full
    (Ethiopia food routes): 595 passed;
  - every test file that names `data_info.yml`, `quantity_reports(`,
    `LSMS_QUANTITY_STRICT`, `_SCREENED_COLUMNS`, `_NEAR_ZERO_COLUMNS` or
    `check_quantities` (232 files, `not requires_s3`, `-n 6`): 7,503 passed, 10 skipped, 1 failed. The failure was `test_gh1288_zero_exit_freshness.py::…[Beta]`, a `make` subprocess for a synthetic country. Run alone, that file passes at base and at head (132 passed each), so the failure is intermittent under load, not this branch.
- **Merge-tree at `816980149`:**
  - clean with GitHub `development` (`2772e8a67`);
  - clean with all 12 open PR heads, fetched at their GitHub SHAs into a
    throwaway shared bare clone in scratch;
  - the mirror's `sweep/*` give the same three conflicts as before: framework
    (CONTENTS append) and the two followups branches (they conflict with
    base too).
- **Not changed.** Site Q prints an estimate offender as `u=Quintal
  11,740,000`, a kilogram total beside the harvest unit that keys its cell.
  `_KG_TOTAL_ON_HARVEST_U` relabels that only for `Quantity_sold_kg`, and the
  ruling did not ask for it.

## §10 Site Q label for the estimate (coordinator request, 2026-12-21), `23e247bd2`

- **What.** `_KG_TOTAL_ON_HARVEST_U` gains `("crop_production",
  "Quantity_kg_estimate"): "kg estimated"`. The comparison phrase now reads
  "TOTAL kilograms <sold|estimated>", and keeps "not the sale's Unit_sold" for
  `Quantity_sold_kg` only, whose message is byte-identical. The warning reads
  `harvest_u=Quintal 11,740,000 kg estimated (x… cell's p90 of … kg
  estimated, cell keyed on t,harvest_u,j)`.
- **Label only.** The dict is read only by `_format_quantity_report`. The new
  test, `test_site_q_prints_the_estimate_as_kilograms_not_harvest_units`,
  requires the structured reports to be identical with and without the entry
  (cells, reference, `rung` `t,u,j`, `u`).
- **Tests** (overlay on `bc5648e26`, then committed):
  - `test_gh2124`, `test_quantity_screen`, mali/niger sold-kg,
    `crop_survey_kg`, `gh1744`, `gh1825`: 163 passed, 1 skipped. The skip is
    `test_quantity_screen.py:699`, warm Tanzania only, by design;
  - `test_gh2124` `requires_s3`: 9 passed.
- **Mutants.** Both caught: the entry dropped, and the phrase hard-coded to
  "sold". 18 in all.
- **Hashes.** `816980149` to `23e247bd2`: 0 of 559 / 2,345 / 45 / 38. Base to
  `23e247bd2`: 25 / 125 / 0 / 1, all Ethiopia (`out/hprl.json`).
- **Merge-tree at `23e247bd2`:**
  - clean with GitHub `development` `33234c920`, with all 13 open PR heads at
    their GitHub SHAs, and with every mirror `sweep/*` except
    `followups-20261219` and `review-followups-20261219`, which conflict with
    base too;
  - the `framework-20261220` CONTENTS conflict seen at `816980149` no longer
    appears.
