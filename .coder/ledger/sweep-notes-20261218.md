# Prior-Art Ledger — sweep-notes-20261218 (notes and diagnostics lane)

> Per-task ledger (copy of `TEMPLATE.md`). Inherits `STANDING.md`; cites
> `CLAUDE.md` and `lsms_library/data_info.yml` rather than re-copying.
> Lane: "Sue (notes lane)". Branch `sweep/notes-20261218`, base GitHub
> development `5f4dfd09b`.

**Search tier used:** ripgrep+git floor. The gitnexus MCP server did not connect
in this session (`CONNECTION_CLOSED`); `rg` call-site sweeps stood in for
`gitnexus_impact` (CLAUDE.md "Code intelligence" table), and `git diff --stat`
plus the tests below for `gitnexus_detect_changes`.

## §1 Task, restated

Seven backlog items, one commit each. Six are documentation of a survey
idiosyncrasy in a country's `_/CONTENTS.org` (or the generated population
record), measured on raw source rows and the held questionnaires. One is
framework: Site Q (`lsms_library/quantity_audit.py`) gains `plot_labor.PersonDays`
in `_SCREENED_COLUMNS`. Site Q is a read-time, report-only screen in
`Country._finalize_result`; it never changes a served value. No item serves a
new field, and no item edits a file PR #2155 edits.

| item | commit | files |
|---|---|---|
| #1969 population round trip | `4ac05ea6f` | `scripts/promote_population_records.py`, `slurm_logs/POPULATION_STATEMENTS_2026-07-21.org`, `Niger/_/population.yml` (regenerated), `tests/test_population.py` |
| #2139 / #2112 Nigeria W1/W2 A3 | `8cf76157e` | `Nigeria/_/CONTENTS.org` |
| #2141 Ethiopia cover flags | `d66476bdc` | `Ethiopia/_/CONTENTS.org` |
| #2124 Ethiopia kg estimate | `7c66ac0d7` | `Ethiopia/_/CONTENTS.org` |
| #1962 Malawi IHPS stratum search | `6bdb3f881` | `Malawi/_/CONTENTS.org` |
| #2034 Malawi `ag_g13_1` | `615e9e0af` | `Malawi/_/CONTENTS.org` |
| #1960 Site Q `plot_labor` | `3aa755f8a` | `lsms_library/quantity_audit.py`, `tests/test_gh1960_plot_labor_site_q.py`, `CLAUDE.md`, `Malawi/_/CONTENTS.org` |

`Niger/_/CONTENTS.org` is in #2155, so #1969's Niger note is here and in the PR
body only.

## §2 Existing machinery (this task's area)

| symbol | path | what it does | tested? | reuse / extend / new |
|--------|------|--------------|---------|----------------------|
| `_SCREENED_COLUMNS` | `lsms_library/quantity_audit.py` | table -> columns Site Q screens (upper tail) | yes (`tests/test_quantity_screen.py`, #1482/#1485, #1967 tests) | extend: one `plot_labor` entry |
| `_screen_cells` | same | per-table comparison keys and rung ladder | yes | extend: a `plot_labor` branch beside #1967's `people_last7days` branch |
| `_cell_references` | same | p90 of positive values per cell, positive-support floor | yes | reuse unchanged |
| `_reports_for`, `_format_offender`, `_format_quantity_report` | same | report dicts and warning text | yes | extend: name stage/worker/source/labor_obs; plot_labor wording |
| `check_quantities` call | `lsms_library/country.py` (`_finalize_result`) | runs Site Q on every read | yes | reuse; `country.py` not touched (in #2155) |
| `build`, `render` | `scripts/promote_population_records.py` | evidence document -> `population.yml` | now yes (`TestPromotionRoundTrip`) | extend: optional `Record source` field |
| `local_tools.get_dataframe` | `lsms_library/local_tools.py` | the only sanctioned reader | yes | reuse for every raw read |

## §3 Definitions & conventions in force

- Site Q rule, report-only contract, own lever `LSMS_QUANTITY_STRICT`: CLAUDE.md
  "Site Q: Present, Non-Null and Impossible".
- `plot_labor` index and `PersonDays`: `lsms_library/data_info.yml` Index Info /
  Columns; the plot axis is `plot_id` (CLAUDE.md "The plot axis is `plot_id`").
- Population records are GENERATED from the evidence document; `.yml` is not a
  build input (CLAUDE.md "The Population Record").
- Dated entries in `CONTENTS.org`; a contradiction of an existing note is
  corrected in place with a dated bracket, not deleted (Ethiopia #2124 note).

## §4 Invariants & assumptions — and the idiosyncrasy behind each item

- **Nigeria (#2139 / #2112): post-planting / post-harvest.** Section A3 is the
  post-harvest visit (`t` 2011Q1 / 2013Q1, `nigeria.PH_QUARTER`). Q6 counts the
  harvest "since the last interview", Q9 screens sales "since the harvest", and
  Q18 values the harvest "since the last visit". So the windows differ, and a
  main-buyer sale can exceed the plot-line harvest with neither answer wrong.
  Q11/Q12 are the MAIN buyer only (GH #824, #1552).
- **Ethiopia (#2141): the cover has one Section 5 flag for two boxes.** The
  forms tick `Sec 5A` and `Sec 5B` separately; the release keeps one letter `_f`
  "(Section 5)". Completion is `hh_saq33_a`. W1-W3 declare no `interview_date`.
- **Ethiopia (#2124): section 9's kg estimate is conditional and renumbered.**
  W4 asks it "IF THE VALUE GIVEN IN Q5 IS IN NON STANDARD UNIT"; the W4/W5 label
  still says "Q4" (the W2/W3 numbering). W1 section 9 takes the harvest in kilos
  with no native unit; the fieldwork report (section 7.6) restricts it to crop-cut
  fields, which the file's 2026-11-09 GH #1570 entry weighs against the enumerator manual
  (corrected 2026-12-19, PR #2169 review).
- **Malawi (#2034 / #1962 / #1960): IHS cross-section beside the IHPS panel.**
  2024-25 Panel rows of the 815 refreshment households are refresh copies of
  IHS6 rows and are left out. Malawi's 3819 holding is partial by design, so
  `add_members=True` must never be used (CLAUDE.md #600 bullets); nothing was
  acquired. Hired person-days run on a much smaller scale than family days.
- **Niger (#1969):** 2021-22's record was hand-reconciled in GH #1134
  (`ea2deddc8`); the evidence document now holds that reconciliation, so the
  generator reproduces it.
- **Site Q never pools labour sources or seasons** (the #1967 precedent for
  `people_last7days`). Measured: Malawi 2019-20 positive p90 112 family, 24
  hired, 14 other days; Togo 2018 107 family, 478 hired.

## §5 Reuse decision

| quantity | decision | reason |
|----------|----------|--------|
| plot-labour reference cell | extend `_screen_cells` | same p90 / floor / K arithmetic; only the keys are table-specific, as for #1967 |
| raw-row counts in the notes | new, throwaway scripts outside the repo | measurement only; nothing served |
| population round trip | extend the generator | the brief's option (a), fold back into the evidence document |

## §6 Open questions for the human

- #2124: serve `s9q06` / `ph_s9q05` as `Quantity_kg`, as a separate column, or not
  at all (triage options a/b/c).
- #2034: if `ag_g13_1` is served (#2011), how to treat rows whose value equals the
  count or implies far under 100 MK per 50 kg bag.
- #2112 / #2139: one shared report-only sales-above-harvest diagnostic across
  countries, or per-country notes only.
- #1962: compare the 3819 file list with the 197 members held, and decide the
  `_/sampling.yml` header.
- #1960: any named `plot_labor` row is a separate adjudication. Also: 13 waves now
  raise under `LSMS_QUANTITY_STRICT=1`, which matters if that lever is ever
  turned on in CI.

---
### Measurements

All raw reads through `get_dataframe` in private `LSMS_DATA_DIR` roots on the
compute node (steps `notes-raw1`, `notes-raw2` at base `5f4dfd09b`); scripts in
`/global/scratch/users/ligon/tmp/sue-compute/scripts-notes/`, outputs in
`.../out/notes-raw1/`, `.../out/notes-raw2/`. PDFs were extracted locally with
pypdf (`-I`), each in its own directory.

**#2139 / #2112 (Nigeria raw A3 rows).** Quantity, same unit code: W1 108 of
3,446 (72 above 2x), W2 60 of 3,317 (32); Q12 positive on all 108 / 60. Value:
Q12 > Q18 on 127 of 3,535 (63) and 83 of 3,457 (40); also restricted to the
same unit and 0 < Q11 <= Q6, 108 of 3,229 and 67 of 3,215. All equal the issues.

**#2141 (Ethiopia covers).** Complete-and-marked at last contact: 25 (18/7/0),
56 (37/18/1), 42 (20/18/4), equal to the issue. Flag counts `16_f/20_f/24_f`:
67/8/0, 260/36/3, 465/43/4. `hh_saq33_a == 1`: 3,762 / 5,123 / 4,703.

**#2124 (Ethiopia section 9).** Kg-unit pairs 9,147 / 3,746 / 2,580 / 3,231,
of which more than 2x apart 272 / 0 / 18 / 0, equal to the issue; estimate =
quantity on 8,773 / 3,746 / 2,555 / 3,231. Quintal (W2 code 2 `KUINTAL`, W3/W4
code 3, W5 code 3 `Quntal`): 642 of 13,969 raw rows against the issue's 645 of
13,972. The issue has more pairs than the raw rows, so a row-dropping repeat rule
cannot be the explanation; not reconciled.

**#2034 (Malawi Module G).** 2,032 of 39,663 and 465 of 11,432 (2019-20); 161
of 32,397 and 24 of 9,541 (2024-25), equal to the issue. Equal maize-bag rows:
median entered value 5 MK (10 in the 2024-25 Panel, 3 rows). Other maize-bag
rows: median 7,500 and 35,000 MK per bag; 981 and 315 below 100 MK per bag.
The issue's farmgate-price check was not repeated. The IHS6 agriculture manual
(45 pages) was searched without truncation: no hit for `\bG ?13`, `13_1|13\.1`,
`estimated value` or `value of ... harvest`, and no page mentions both "value"
and "harvest".

**#1962 (Malawi documents).** Whole-word `/strat/` hits: 2016 BID pp. 3, 5;
DDI 2939 p. 7; IHPS 2010-2019 report pp. 11, 20-21, 124; IHPS 2024 BID pp. 5,
16-20, 23, 25, 28; IHPS 2024 report pp. 18-19. Design text, tables and weights
only; no stratum variable or file is named.

**#1960 (Site Q on `plot_labor`).** Cold, private roots, 15 countries, base
`5f4dfd09b` (step `notes-plb-base`) against `4ac05ea6f` with the patch
(`notes-plb-head`, patch sha256 `422738d4...`). The committed file
(`3aa755f8a`, sha256 `c7497761...`) differs from the measured patch in four hunks,
none of them in what a cell judges: the module docstring paragraph, two code
comments ("Issue 1960" -> "GH #1960"), and the `plot_labor` comparison text in
`_format_quantity_report` (reworded so stage and worker read as the finer cell).
A docstring-only version was confirmed AST-identical to the measured patch; the
last three hunks came after that check. The final tests and hash probe ran on the
committed file.

| country | wave | named / rows in wave | max ratio |
|---|---|---|---|
| Benin | 2018-19 | 6 / 10,738 | 104.0 |
| Benin | 2021-22 | 7 / 10,254 | 3,171.3 |
| Burkina Faso | 2018-19 | 2 / 16,987 | 144.2 |
| Cote d'Ivoire | 2018-19 | 2 / 22,264 | 133.0 |
| Ethiopia | 2011-12 | 3 / 62,672 | 300.0 |
| Ethiopia | 2013-14 | 4 / 68,494 | 226.3 |
| Ethiopia | 2015-16 | 6 / 70,312 | 450.0 |
| Ethiopia | 2018-19 | 1 / 39,984 | 267.6 |
| GhanaSPS | 2009-10 | 1 / 30,864 | 166.7 |
| Malawi | 2016-17 | 1 / 24,946 | 625.9 |
| Malawi | 2019-20 | 5 / 30,481 | 1,041.8 |
| Mali | 2017-18 | 8 / 37,214 | 333.4 |
| Uganda | 2009-10 | 2 / 32,758 | 531.6 |

48 named, 13 reports, 8 countries; 907,857 of 912,499 rows judged (finite
`PersonDays`). GhanaLSS, Guinea-Bissau, Niger, Nigeria, Senegal, Tanzania and
Togo name nothing. All 15 frames `assert_frame_equal` to base. Malawi 2019-20
`cs-19-104011740093` / `RG02_R01` / hired, 15,000 days: named, reference 24,
ratio 625.0. Strict: each of the 13 waves raises `QuantityImplausibleError`
(none did on base, which filed 0 `plot_labor` reports); Nigeria, Niger and Togo
all-waves controls do not raise. Cost: 41.2-43.3 ms of 1,012-1,130 ms over five
warm Ethiopia reads (272,925 rows, the largest frame), by a spy on
`country.check_quantities`.

Keying choice, offline on the base frames: pooling `(t)` names 35 rows; any
source-keyed cell names 48. The landed two-rung ladder never pools source or
season; a single finest rung judges 149 fewer GhanaSPS rows.

### Hashes

Config-only probe (`hash_probe.py`: `tch`, `wih`, `btf`, `fwimp`), base
`5f4dfd09b` (`notes-hp-base`). Positive control (a no-op statement in
`local_tools.df_data_grabber`, `notes-hp-pos`): btf 44/44, fwimp 11/38, tch
547/547, wih 2,250/2,280.

- `4ac05ea6f` (#1969): btf 0/44, fwimp 0/38, tch 0/547, wih 0/2,280 (30 `None`
  both sides).
- `615e9e0af` plus the final `quantity_audit.py` before the comment/message
  rewording (`notes-hp-1960`): 0/44, 0/38, 0/547, 0/2,280.
- `3aa755f8a`, the committed head of all seven items, clean checkout
  (`notes-final`): btf 0/44, fwimp 0/38, tch 0/547, wih 0/2,280 (30 `None` both
  sides).

### Tests and mutants

- #1969: `tests/test_population.py` 66 passed. Mutant A (render ignores the
  `Record source` override) and mutant B (evidence document reverted to base)
  each fail `test_build_and_render_reproduce_every_committed_population_yml`
  ("would rewrite ['Niger']"); both restored.
- #1960: `tests/test_gh1960_plot_labor_site_q.py` 11 passed locally (the
  `requires_s3` Malawi test deselected there). Mutant "no registry entry" fails 2
  tests; mutant "source dropped from the keys" fails 6; both restored.
- Final node run at `3aa755f8a`, clean checkout, cold private root (`notes-final`,
  `pytest -n 4 --dist=loadfile`, BLAS pinned, `LSMS_BUILD_WORKERS=1`):
  `test_gh1960_plot_labor_site_q.py`, `test_population.py`, `test_quantity_screen.py`,
  `test_gh1482_1485_quantity_diagnostics.py`, `test_gh1493_near_zero_screen.py`,
  `test_gh1559_survey_kg_price_screen.py`, `test_gh1569_sold_diagnostics.py`,
  `test_gh1739_purchase_quantity_audit.py`, `test_gh1744_feature_audit_site_q.py`,
  `test_gh1755_reported_kg_factor_price_screen.py`, `test_gh1825_site_q_strict_audit.py`,
  `test_gh1967_malawi.py`: **364 passed, 1 skipped**. The skip is
  `test_quantity_screen.py:699`, gated on a warm Tanzania 2020-21 parquet that a
  cold root lacks. The `requires_s3` test `test_malawi_15000_hired_days_are_named`
  ran (its warning, with the committed comparison text, is in the warnings
  summary) and passed. (An earlier run on the pre-rewording file, `notes-pt-1960`,
  gave the same count; not cited as the record.)
- `git diff --check 5f4dfd09b...HEAD`: clean.
- Documentation items: no tests; every number re-read from the step outputs.

### Conflicts and disclosures

- **`AGENTS.md` and #2155 (open).** `CLAUDE.md` is a symlink to `AGENTS.md`
  (mode 120000), so the requested CLAUDE.md row edits `AGENTS.md`, which the lane
  brief lists among #2155's shared files. #2155's pushed head `53cb61d90` (94
  files) touches neither, but it also lacks `transformations.py`, `ehcvm.py`,
  `data_info.yml` and `mkdocs.yml`, which the brief lists, so the brief may be
  ahead of it. Not reverted, because the brief asks for the row. To defer it, drop
  the one `AGENTS.md` hunk of `3aa755f8a` and re-apply this row, verbatim, after
  the line beginning `| \`people_last7days\` hours (GH #1967) |` in the Site Q table:

  ```
  | `plot_labor.PersonDays` (GH #1960) | The upper screen. A cell keeps country, wave, labour source and any season, and also stage and worker where the cell has enough positive rows; sources and seasons never pool (Malawi 2019-20 hired p90 24 days against family 112, Togo 2018 hired 478 against family 107). Cold, 15 countries, 2026-12-18 (`5f4dfd09b` against it with the screen): 48 rows named in 13 reports across 8 countries, of 907,857 judged; one is Malawi 2019-20's 15,000 hired days on one plot (625x). Every served frame is unchanged. 13 waves newly raise under `LSMS_QUANTITY_STRICT=1`: Benin 2018-19 and 2021-22, Burkina Faso and Cote d'Ivoire 2018-19, Ethiopia 2011-12, 2013-14, 2015-16 and 2018-19, GhanaSPS 2009-10, Malawi 2016-17 and 2019-20, Mali 2017-18, Uganda 2009-10. Cost 41-43 ms of a 1.0-1.1 s warm Ethiopia read (272,925 rows). 0 of 547 / 2,280 / 44 / 38 hashes |
  ```
- **Commit-message form.** The bodies of `7c66ac0d7` and `6bdb3f881` cite
  "GH #1570" and "GH #1577" (the notes they correct), and `3aa755f8a` cites
  "GH #1960" in code comments. None is a closing keyword, but the brief asked for
  "(issue N)"; history was not rewritten.
- **gitnexus.** The MCP server did not connect; `rg` stood in. No build-time
  `.plot_labor(` caller exists and no test pins `plot_labor` warnings.

---
### Phase 3 — verification

- `_SCREENED_COLUMNS["plot_labor"]` — OK (anchored on §2, §3): one entry,
  upper tail only, no lower-tail entry.
- `_screen_cells` `plot_labor` branch — OK (§4): never pools source or season,
  the #1967 precedent; `labor_obs` names a row and never keys a cell.
- `_reports_for` / `_format_offender` / `_format_quantity_report` — OK (§2):
  naming and wording only; `check_quantities` still returns its input frame
  (frames equal on all 15 countries).
- `promote_population_records.py` `Record source` — OK (§3): the generated file
  stays generated; the evidence document is the one place to revise.
- Documentation entries — OK (§4): each names its idiosyncrasy and changes no
  served value.

---
### Draft PR body

**Title:** Notes and diagnostics: Site Q screens plot-labour person-days; five country notes; population records round trip

Seven backlog items from the notes lane, one commit each. One is a read-path, report-only screen; one makes a generated record reproducible; five are country notes measured on raw source rows and the held questionnaires. No served value changes anywhere: every `plot_labor` frame is equal to base, and no item serves a new field.

Resolves #1960
Resolves #1969
Addresses #2139
Addresses #2112
Addresses #2141
Addresses #2124
Addresses #2034
Addresses #1962

### Framework: Site Q screens `plot_labor.PersonDays` (#1960, `3aa755f8a`)

- `plot_labor: ("PersonDays",)` joins `quantity_audit._SCREENED_COLUMNS`, upper tail only. A cell keeps country, wave, labour source and any season, split further by stage and worker where that cell holds the positive-support floor. Sources and seasons never pool, following #1967. Malawi 2019-20's hired p90 is 24 days against 112 family; Togo 2018's is 478 hired against 107 family. `labor_obs` names a row and never keys a cell.
- Measured cold in private roots, all 15 countries that declare `plot_labor`, base `5f4dfd09b` against it with the screen:
  - 48 rows named in 13 reports across 8 countries, of 907,857 judged: Ethiopia 14, Benin 13, Mali 8, Malawi 6, Burkina Faso 2, Cote d'Ivoire 2, Uganda 2, GhanaSPS 1.
  - Malawi 2019-20's 15,000 hired days on one plot (`cs-19-104011740093`) are named at 625x a reference of 24.
  - Every served frame is equal to base.
- 13 waves newly raise under `LSMS_QUANTITY_STRICT=1`: Benin 2018-19 and 2021-22, Burkina Faso and Cote d'Ivoire 2018-19, Ethiopia 2011-12 / 2013-14 / 2015-16 / 2018-19, GhanaSPS 2009-10, Malawi 2016-17 and 2019-20, Mali 2017-18, Uganda 2009-10. Nigeria, Niger and Togo (all waves) do not.
- Cost: 41-43 ms of a 1.0-1.1 s warm Ethiopia read, the largest frame (272,925 rows).
- A CLAUDE.md Site Q row and a dated Malawi note record this. Adjudicating a named row is a separate decision.

### Generated records: the population round trip (#1969, `4ac05ea6f`)

`scripts/promote_population_records.py` used to overwrite Niger 2021-22's hand-reconciled record (GH #1134, `ea2deddc8`). The reconciliation now lives in the evidence document, `slurm_logs/POPULATION_STATEMENTS_2026-07-21.org`, with an optional `Record source` field that the script reads. A re-run reproduces every committed `population.yml` byte for byte, and `tests/test_population.py::TestPromotionRoundTrip` pins that. `Niger/_/population.yml` changed form only: a folded locator became a single-quoted scalar, and every parsed field is identical.

*Niger note (here rather than in `Niger/_/CONTENTS.org`, which #2155 edits).* Revise a population record in the evidence document, never in the generated `population.yml`. Niger 2021-22's four blocks are the one entry that is not verbatim, as the document says. Section 4's search record still stands: the INS report naming Bosso and Banibangou was not among the sources searched.

### Country notes (documentation only)

- **Nigeria W1/W2 A3 (#2139, #2112, `8cf76157e`).** The visits are post-planting/post-harvest, and Section A3's questions do not share one reference period: Q6 is the harvest since the last interview, Q9 sales since the harvest, Q11/Q12 the main buyer, Q18 the hypothetical value of the harvest since the last visit. Page numbers are given for both forms. The raw-row counts reproduce both issues exactly. By quantity: 108 of 3,446 and 60 of 3,317. By value: 127 of 3,535 and 83 of 3,457, and after the restriction 108 of 3,229 and 67 of 3,215.
- **Ethiopia ESS1-3 cover (#2141, `d66476bdc`).** The forms tick Sec 5A and Sec 5B separately, but the release has one flag per contact, `hh_saq16_f` / `20_f` / `24_f` "(Section 5)". Field completion is `hh_saq33_a`. The issue's counts reproduce exactly: 25 / 56 / 42.
- **Ethiopia section 9 kg estimate (#2124, `7c66ac0d7`).** This corrects the GH #1570 sentence "the released estimatedKG field remains unidentified". The field is `s9q06` (W4/W5) and `ph_s9q05` (W2/W3), checked against the labels and the W2/W3/W4 forms. The kg-pair counts reproduce the issue (272 / 0 / 18 / 0 differ by more than 2x). The quintal count is 642 of 13,969 raw rows against the issue's 645 of 13,972; the issue has more pairs, so this is not a repeat-rule difference, and it is not reconciled. The field is not served.
- **Malawi IHPS stratum (#1962, `6bdb3f881`).** The held IHPS 2016 BID, DDI 2939, IHPS 2010-2019 report, IHPS 2024 BID and IHPS 2024 report were searched page by page. They contain design text, stratum tables and weights only. None names a released stratum variable or file for the 2016-17 or 2019-20 panel households. No IHPS 2019 BID is held. Nothing was acquired.
- **Malawi Module G `ag_g13_1` (#2034, `615e9e0af`).** The forms print G13_1 with an MK column. The held IHS6 agriculture manual gives no G13 or G13_1 instruction; its only scale rule is "Record monetary amounts in Kwacha with no decimal point" (p. 4). The per-arm counts reproduce the issue exactly. The equal maize-bag rows enter about 1 MK per 50 kg bag, against medians of 7,500 and 35,000 MK per bag on the other rows. The field is not served.

### Cache

Config-only hash probe, base `5f4dfd09b` against `3aa755f8a`: 0 of 547 `tch`, 0 of 2,280 `wih` (30 `None` on both sides), 0 of 44 `btf`, 0 of 38 `fwimp`. A positive control (a no-op in `local_tools.df_data_grabber`) moved 547 / 2,250 / 44 / 11. Site Q's callables are in `_EXCLUDED_CALLABLES`, and `.yml` and `CONTENTS.org` are not build inputs.

### Tests

At `3aa755f8a`, cold, on the node: 364 passed, 1 skipped (a warm-cache-gated Tanzania test) across `test_gh1960_plot_labor_site_q.py` (including the Malawi `requires_s3` test), `test_population.py` and the ten Site Q test files. Mutants: dropping the `plot_labor` registry entry fails 2 #1960 tests; dropping `source` from the cell keys fails 6. For #1969, a render that ignores the `Record source` override fails the round-trip test, and so does an evidence document reverted to base. `git diff --check 5f4dfd09b...HEAD` is clean.

### Left open, with a draft narrowing for each

- **#2124**: narrow to the ruling. Should `s9q06` / `ph_s9q05` be served (a) as `Quantity_kg`, (b) as a separate optional column, or (c) not at all? The note is corrected. The 3-pair quintal difference against the issue's count (the issue has more pairs) is unexplained.
- **#2034**: narrow to how to treat `ag_g13_1` rows whose value equals the count, or implies far under 100 MK per 50 kg bag (981 and 315 such rows besides the equal ones), if #2011 serves the field. The issue's farmgate-price check was not repeated.
- **#1962**: compare the IHPS release 3819 file list with the 197 members held (99 + 98 of 396), then write the `_/sampling.yml` header. The documents are done.
- **#2112 / #2139**: the shared report-only sales-above-harvest diagnostic (with #2140, #2144, #2146) awaits a ruling. The Nigeria W1/W2 note is done.
- **#2141**: the note is done. The issue's other ask (keep these flags apart from `hh_saq33_a` once W1-W3 date support is extended) is conditional on future work and is recorded in the note. The coordinator may count it as covered and change this to Resolves.

### For the reviewer

- **Open conflict with #2155: `AGENTS.md`.** `CLAUDE.md` is a symlink to `AGENTS.md`, so the Site Q row in `3aa755f8a` is a one-line insertion in `AGENTS.md`, which the lane brief lists among #2155's shared files. #2155's pushed head `53cb61d90` touches neither file (94 files, read-only `gh`). But it also does not yet touch `transformations.py`, `ehcvm.py`, `data_info.yml` or `mkdocs.yml`, which the brief lists too, so the brief may describe a later state of #2155. If it conflicts, drop that one hunk and re-apply the row (verbatim in the ledger) after #2155 merges.
- The gitnexus MCP server did not connect, so `rg` call-site sweeps stood in for it. No build-time `.plot_labor(` caller exists, and no test pins `plot_labor` warnings.

Sue (notes lane)

🤖 Generated with [Claude Code](https://claude.com/claude-code)
