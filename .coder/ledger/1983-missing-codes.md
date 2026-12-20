# Prior-Art Ledger — 1983 missing-value codes: census and decode design (phase 1)

> Per-task ledger. Inherits `STANDING.md` §0; cites `CLAUDE.md` and
> `lsms_library/data_info.yml` rather than copying them. Governing ruling:
> the maintainer's comment on #1983, "Policy for missing-value codes
> (maintainer ruling, 2026-12-17)", cited below as **R1–R6** in its own order.
> Phase 1 measures and designs. It decodes nothing.

**Search tier used:** ripgrep + git (floor). The gitnexus MCP server failed to
connect. Line anchors are as of `7b6161401` and were re-read with `sed` before
citing. Prefixes: `CO` = `lsms_library/country.py`, `LT` = `local_tools.py`,
`SA` = `source_access.py`, `DA` = `data_access.py`, `C/` =
`lsms_library/countries/`.

**Evidence.** Aggregates without label text are committed in
`.coder/ledger/1983-missing-codes-census/`. The inventory and the label-text CSV
(`tierA_candidates.csv`, 7.7 MB, 39,195 label rows) are private under
`$SUE_OUT=/global/scratch/users/ligon/tmp/sue-compute/out/sue1983-ecb7a0e/`
(`native-fields-v2/`, `census/`, `meta-v2.jsonl`). Tools:
`bench/sentinel_audit/{fetch,scan,census,hash_probe}.py` and the node drivers
`run_rescan.sh` / `run_scan_only.sh`.

## §1 Task, restated

A survey field can store a number such as 99, 9998 or -999999999 that means
refusal, don't know, not applicable or missing. The library serves it as a
measured value, a price input or a category unless a local edit removes it.
Six such edits exist (#2020, #2054, #2058, #2073, #2076, #2074/#2077). R1–R6
replace them with one mechanism:

- **Decisions** are keyed per (file, variable, code). Each has a meaning, evidence and a tier.
- **Tiers:**
  - A is decoded without review: an exact nonresponse label, or a format-defined missing value.
  - B is adjudicated.
  - C is suspect: kept and flagged.
- **Where and how:** decoding happens at the source read, before visits are combined, units converted or prices estimated, with amount and quantity paired.
- **Report:** counts by reason; raw values stay reachable through native access.
- **One per-country decision file** is a build input read by both YAML and script readers.
- **Acquisition** scans new inputs.
- **Order of work:** by share of the served total.

This phase widens the screen to `9+[789]`, rescans the corpus, measures the
label rule and settles the design.

## §2 Existing machinery (this task's area)

| symbol | path:line | what it does | tested? | reuse / extend / new |
|---|---|---|---|---|
| `get_dataframe` | LT:2401 | the one sanctioned reader. `.dta` via `from_dta` (LT:2591), with old releases through pyreadstat `apply_value_formats=convert_categoricals` (LT:2609-2611) | yes | **extend**: the decode point (§5) |
| `stata_missing_map` | LT:2247-2292, 2603; CO:2983; C/CotedIvoire/2018-19/_/data_info.yml:224-229 | maps chosen Stata extended tags to label strings (#1561) | yes | **precedent**: a per-column read option, validated |
| `df_data_grabber` | LT:2823, read at LT:2894-2895 | the YAML reader. Formatters and `mapping:` run after the read | yes | unchanged; inherits the decode |
| `Wave.grab_data` / `get_data` | CO:2955-3003 | `convert_cat = data_info_dic.get('converted_categoricals') is None` (CO:2956). **A generic decode already exists**: it replaces a frame maximum above 1e99 (Stata's 2**333 legacy missing) with NaN, YAML path only (CO:2993-3000) | partly | **fold into tier A** (format-defined) |
| `apply_datetime_specs` + `sentinels:` | CO:3007; `datetime_parse.py:701`, `:830`, `:1154-1159` | the only declarative sentinel key; scope is calendar columns | yes | **pattern** for the report (§3) |
| datetime report carrier | `datetime_parse.py:492` (ledger), `:566` (accessor), `:591` (replay), `:215` (lever); LT:3827, LT:4355 `to_parquet(datetime_audit=)` | file, stamp, replay filtered by wave, own strict lever | yes | **copy the shape** |
| native access | CO:2107 `Wave.sources`; SA:261 `WaveSources`, SA:330 `uses`, SA:369 `read` → `get_dataframe(..., convert_categoricals=False)` (SA:243, 258, 392) | raw values at native grain | yes | must **opt out** of the decode |
| hash machinery | CO:1860 `_BUILD_INPUT_SUFFIXES`; CO:2190 `Wave._input_hash` (`binp:` CO:2318); CO:6157 `_own_table_cache_hash` (`cscheme` CO:6224, `cbinp` CO:6270) | content hashes | yes | **extend by name** (§5) |
| `ATTRS_CARRIERS` | `lsms_library/feature.py:142` | re-attaches `attrs` records after the Feature concat | yes | add one entry |
| acquisition | DA:2414 `populate_and_push` (files at DA:2508-2518); DA:2987 `add_wave` (files at DA:3217-3219) | lands files, then `dvc add`/push | yes | **hook** after the files land |
| local fixes beyond the six | C/Niger/_/niger.py:538-561 (2011-12 food: 9999; 99999 in passage 2; 999 only with unit 99), :2229-2236 and :2373-2380 (#1088); C/Niger/2011-12/_/crop_production.py:52-57; C/Mali/2014-15/_/people_last7days.py:107 (hours 99/999/9999) | exact masks in scripts | yes | **migrate** (§5) |

**Scale of the scattered fixes.** Literal nine runs in `C/` occur in **85 `.py`
and 46 `.yml` files**, matched as whole words (`rg -lP '\b9{2,}\b'`). That
reproduces the ruling's 85/46. Files containing `9999` number 37/12; that was
subagent A's figure. 768 `mapping:` blocks exist in wave `data_info.yml`.
`census.py mappings` finds:
- 143 nonresponse-label keys mapped to null;
- 21 candidate-code keys mapped to null;
- **89 nonresponse-label keys mapped to a non-null value**: `Non-concerné`→False 75, `Manquant`→False 10, `Manquant`/`manquant`→Other 4, in seven EHCVM countries (`yaml_mappings.json`).

## §3 Definitions & conventions in force

- **Policy:** R1–R6, verbatim in the #1983 ruling comment. Candidate codes (R1) match `9+[789]`, signed, with decimal and single-precision variants, plus 77/88… and −1…−9.
- **A cache stores data before `_finalize_result`:** CLAUDE.md "Cache vs. API". A decode at the read is baked into L2 parquets, so it is a build change and pays the cache cost in §5.
- **`countries_root()` is read-only at runtime:** CLAUDE.md, that section. A generated table cannot be written at read time; acquisition is the one sanctioned writer.
- **Sibling `.yml` placement:** CLAUDE.md, Population §"Config placement is load-bearing". `population.yml`, `sampling.yml` and `derivations.yml` must *not* be build inputs.
- **Report-carrier pattern:** CLAUDE.md "Dates" (ledger, stamp, replay, lever), "Site Q/I" (own lever, no allowlist), and "Derived Values" (`_ATTRS_CARRIERS`).
- **`Unknown` u sentinel, and NaN index keys deleted by `groupby`:** CLAUDE.md Site I (GH #842/#847).
- **Failure ≠ absence:** CLAUDE.md GH #1546. New errors subclass `Exception`.

## §4 Invariants, assumptions and measurements

### 4.1 Rescan coverage reproduces RESULTS.md exactly

- **Run:** node `n0041`, private L1 `/local/job43407955/data/sue1983-ecb7a0e`.
- **Fetch:** all opened sidecars through `_ensure_dvc_pulled` only (`bench/sentinel_audit/fetch.py`). Result: 42.5 GB, 0 unavailable, 251 DVC-directory members.
- **Scan:** 22 shards, ≤ 0.76 GB RSS each, about 4.5 min.

| | RESULTS.md | v2 rescan |
|---|---:|---:|
| tracked sidecars | 11,673 | 11,673 |
| inputs (direct + members) | 9,405 + 497 = 9,902 | 9,405 + 497 = **9,902** |
| columns | 361,624 | **361,624** |
| cells | 7,687,632,254 | **7,687,632,254** |
| reader-null-only / dictionary unavailable | 10,891 / 1,250 | 10,891 / 1,250 |
| ≥ four nines / alias-only / mixed / label-linked | 6,785 / 1,041 / 97 / 374 | **6,785 / 1,041 / 97 / 374** |
| reader gaps; errors | 67 + 7 schema-only; 2 | same; 2 |
| YAML references at one position; distinct fields | 5,595 of 5,694; 4,574 | 5,595; 4,574 (exact case) |

Reproduction notes:
- The four-nines counts were recomputed on the 16 December vocabulary. `census._old_name` drops the new `9+[78]` tokens from joined names.
- The first pass (v1) found 9,862 inputs and 360,708 columns. The node image lacks `xlrd`, so 110 `.xls` reads failed: 40 direct, all under `Documentation/`, and 70 members (CotedIvoire 45, Peru 25).
- v2 installed `xlrd==2.0.1` with `pip --target /local/job43407955/sue1983-site` (`run_scan_only.sh`). With it, the shortfall closes and the two remaining errors match RESULTS.md.
- Matching variable names with case folding gives 5,592. The three-reference gap is Mali `s07bq03a`/`s07Bq03a` and Uganda 2005-06 `PID`/`pid`, twice.

### 4.2 Candidate classes, widened screen (`classes.json`)

The screen has 499 tokens. Per column, a column with several classes counts in each.

| class | columns | candidate cells | countries + other collections |
|---|---:|---:|---:|
| 9 repdigits (99…) | 23,762 | 6,003,800 | 37 + 11 |
| 9…8 (98, 998, …) | 14,670 | 2,412,482 | 37 + 11 |
| 9…7 (97, 997, …) | 10,187 | 1,248,287 | 37 + 11 |
| 8 repdigits | 14,510 | 6,099,531 | 37 + 11 |
| 7 repdigits | 12,983 | 5,185,803 | 37 + 11 |
| −1…−9 | 1,538 | 1,059,244 | 24 + 9 |
| any decimal token | 2,720 | 267,553 | 36 + 10 |
| any negative long token | 1,639 | 1,971,106 | 21 + 3 |
| shared single-precision value (joined, or a round-number alias) | 1,155 | 118,249 | 25 + 6 |

Footnotes:
- "Countries" are the 37 of `ll.countries()` with microdata; Nepal has none.
- By width, two digits dominate: 27,967 columns and 16.9M cells. Widths 4, 5 and 6+ hold 3,761, 1,084 and 2,929 columns (`series_by_width`).
- **New in this screen:** `9+8` and `9+7` above two digits add 3,616 and 2,190 width-3+ integer columns. 97 and 98 themselves were also new.

**Read sites** (`sites.jsonl`, configuration only):
- YAML: 5,694 variable references, of which 5,274 are label-converting and 393 code-preserving.
- Scripts: 2,153 literal references. The conversion mode is unknown for 1,438, code-preserving for 402, label-converting for 257 and mixed for 56.
- A column is read at variable level if a YAML declaration names it, or if a script that references the file contains the variable name as a literal. The second test (`script-variable`) is an upper bound.
- Columns read at variable level, by class:

| class | YAML | script variable | script file only | YAML file only | unread | container member | carries a nonresponse label (scanner substring hint) |
|---|---:|---:|---:|---:|---:|---:|---:|
| 9 repdigits | 754 | 611 | 2,165 | 1,769 | 17,539 | 924 | 2,637 |
| 9…8 | 652 | 517 | 1,269 | 839 | 10,909 | 484 | 595 |
| 9…7 | 459 | 305 | 732 | 613 | 7,723 | 355 | 108 |
| 8 repdigits | 495 | 432 | 1,037 | 781 | 11,219 | 546 | 442 |
| 7 repdigits | 527 | 432 | 885 | 679 | 9,940 | 520 | 19 |

**What cannot be established for scripts.** Static analysis gives literal
paths and literal names only. A dynamically built path is invisible, and a
literal name does not prove the column is served. Counts are per path, so
duplicate payloads count twice.

### 4.3 Tier A census (`tierA_tally.json`, `tierA_summary.json`)

A label row is a (file, variable, stored code) carrying a value label. Matching
uses the exact stored number (RESULTS.md, #2082). The counts below cover
screened codes in the 37 countries.

| match | rows | with cells | cells |
|---|---:|---:|---:|
| raw label = a scanner phrase (`_hint(exact=True)`) | 10,421 | 1,798 | 906,959 |
| exact after removing a code echo ("98. Ne sait pas") | 252 | 218 | 75,213 |
| substring only | 2,254 | 125 | 42,337 |
| no hint | 5,609 | 2,500 | 3,272,192 |

**Proposed rule** (`census.proposed_kinds`):
- **Normalisation:** remove the code echo, a "(do not read)" instruction and enclosing punctuation.
- **Match:** the whole label must equal a phrase from a closed list per meaning (unknown, refusal, skip, missing). A compound of listed phrases is accepted ("Don't know/Refused"). Anything else in the label refuses it.
- **Echo check:** a label that repeats a *different* number than the stored code is refused.

The rule admits:
- all 10,421 raw-exact rows;
- the 252 echo rows;
- 2,158 substring rows (6,258 cells: "Refuse to answer", "Ne sait pas (Ne pas lire)", "N/A, no response"…);
- 17 rows the scanner missed ("Non concerné", "Unsure", "Not known": 15,987 cells).

In total: **12,848 rows, 2,117 with cells, 1,004,417 cells**, in at least 26 countries (the largest single bucket; the union was not computed).
The scope is the 37 countries. Across all 48 collections, Nicaragua's "Inap" adds about 3.2M cells.

**False positives refused.**
- 96 substring rows (36,079 cells) are refused. They are substantive or qualified labels. The largest is "no aplica/no habla con esas personas" (Guatemala, 16,143 cells). Others: "Parcage directe/Ne sait pas", "Refused to accept storybooks", "DK-see district", "missing year", "Not applicable (never borrowed money)", "Don't Know / weight not measured at birth".
- The echo check refuses the 2 normalized-exact rows: Tajikistan 2007 `m7aq18` labels −8 as `0 "don't know"`, a malformed label-set entry (3,375 cells).

**False negatives** (tier B candidates; counts are rows/cells):

| label | country | rows | cells |
|---|---|---:|---:|
| bare `na` (unit columns with 40-label sets) | GhanaLSS 2005-06 | 5 | 25,397 |
| `nr`/`NR` | Nigeria, Panama | 421 | 20,099 |
| `NV` | GhanaSPS | 28 | 19,729 |
| `missing year`/`missing date` | Uganda | 5 | 17,136 |
| "si NC écrivez 9999" (questionnaire text stored as a label) | Niger 2021-22 | 13 | 39,053 |
| the label "99" (a number, excluded by R3) | Uganda | 8 | 29,644 |
| "no aplica/no habla con esas personas" | Guatemala | 13 | 16,143 |

The large no-hint residue is not nonresponse:
- food and asset items coded 97–99 (`Gombo frais`, `Avocats`);
- list terminators (`End of List`, "No other response given");
- status labels (`DEAD`, `LIVING OUTSIDE OF HH`);
- `None` (excluded by R3).

The metadata pass (`meta-v2.jsonl`, 2,702 Stata/SPSS files, 0 errors) shows 121
proposed rows on label sets with more than 25 entries. All are nonresponse on
education, occupation and unit lists, for example Nigeria NLSS
`s01q15 −9 "DON'T KNOW"`.

**Format-defined half of tier A** (`format_missing.json`):

| kind | columns | cells | columns read by YAML / script variable |
|---|---:|---:|---:|
| Stata extended tags | 8,589 | 5,022,573 (`.a` 4,519,201, `.d` 343,078, `.n` 131,079, `.r` 17,157, `.b` 11,705, `.c` 353) | 154 / 144 |
| Stata 104/105 legacy system missing (2**333) | 14,381 | 44,492,676 | 47 / 13 |
| SPSS user-missing | **0** declared | — | — |

### 4.4 What `get_dataframe` returns, per reader

Measured synthetically with pandas 3.0.6 and pyreadstat 1.3.6
(`/local/job43405246/tmp/sentinel/agentB/exp_a.out`, spot-checked).

| reader | labelled code | unlabelled code | format-defined missing |
|---|---|---|---|
| `.dta`, default | its **label string**, so an object column mixes numbers and strings | number | `.`, `.a`–`.z` → NaN, tag lost (unless `stata_missing_map`) |
| `.dta`, `convert_categoricals=False` | number | number | NaN |
| `.dta` 104/105/108 | as above | number | 2**333 → NaN. Measured through `get_dataframe` on the node: 0 of 26 script-read legacy columns keep it (GhanaLSS 1991-92 `S8H`, 1998-99 `SEC8H`, Panama 1997 `GAST-A`; null counts equal the scanner's 2**333 counts). CO:2993-3000 and C/GhanaLSS/1991-92/_/food_acquired.py:152-156 are a second guard |
| `.sav` | category/label | number | user-missing → NaN even when labelled; there is no option to keep it |
| `.csv`/`.tab` | — | number or string | `NA`/`N/A`/empty → NaN; `.` stays a string |
| `.dat`+`.dct`, XPORT, `.xlsx` | — | number | `.` → NaN (DAT) |

**Consequences:**
- Under the default read, a (file, variable, *code*) key cannot match after the read, because the code has already become a string.
- Of the proposed rows read at variable level, 387 are on YAML reads: 370 label-converting (175,240 cells) and 17 code-preserving (443 cells). 74 are on script reads (81,451 cells; 16 code-preserving, 3,411 cells).
- So most tier-A cells that reach a table arrive today as **label strings**. Those strings are handled by `mapping:` (§2), turned into NaN by a numeric formatter, or served as a category.
- **A default-on decode therefore changes every consumer of those strings, not only the 89 mappings.** 52 country/wave `.py` files in 19 countries compare against a nonresponse label string 111 times (`'Manquant'`, `"Don't know"`, `'Ne sait pas'`, `'NSP'`, `'N/A'`…; the library's own `'Unknown'` sentinel excluded). A categorical column that serves "Don't know" as a category today would serve NA.

### 4.5 Landmines (each is a design constraint)

- **Mali #2020 eligibility runs on raw values.** `eligible = qpos | epos` is computed before the mask (C/Mali/2014-15/_/mapping.py:126-134). A decode at the source therefore removes rows that have a coded quantity and no payment. Migration is **not byte-identical**.
- **Niger #2076 separates a blank from a code.** `blank_age = age.isna()` comes before `.replace([98, 99], pd.NA)` (C/Niger/2014-15/_/people_last7days.py:66-71). Once a source decode turns both into NaN, the script cannot tell them apart.
- **Burkina #2054 re-reads raw values.** It checks row order against a raw re-read (`_panel_expenditure`, C/Burkina_Faso/2021-22/_/mapping.py:143-161). Its checking re-read must opt out of the decode.
- **Some decisions are conditional.** Niger 2011-12 masks 999 only where the unit is 99 (niger.py:554-555). The key (file, variable, code) is not always enough.
- **A decoded index key is deleted by `groupby`** (Site I). Examples: a unit `u` coded 99 "manquant" (Niger 2011-12 `ms13q03b`, YAML code-preserving) and a crop `j`.
- **89 existing mappings serve a nonresponse label as a value** (§2). `Non-concerné`→False in EHCVM `s14q04*` treats "not affected" as a substantive answer.
- **Two readers bypass `get_dataframe`:** `pd.read_stata` (C/GhanaLSS/_/ghanalss.py:132) and `pyreadstat.read_dta` (C/Malawi/_/malawi.py:1533-1535).

## §5 Reuse decision — the design

| quantity | decision | reason |
|---|---|---|
| decision file | **new** `C/{C}/_/missing_codes.yml` (curated tiers B/C) plus a **generated** `C/{C}/_/missing_codes_tier_a.yml`, both hashed **by name** | R4 asks for one per-country file. Placement is a sibling of `population.yml` (§3) |
| loader | **new** `lsms_library/missing_codes.py` | modelled on the `derivations.yml` loader and the `PopulationRecord` vocabularies |
| decode | **extend** `get_dataframe` (LT:2401) | the only point both YAML and script reads pass through |
| report | **copy** the datetime carrier | measured pattern, already replayed warm |
| generic >1e99 replacement | **absorb** into tier A (format-defined) | CO:2993-3000 is a YAML-only tier-A decode today |

### 5.1 Decision file

**Curated file** (`missing_codes.yml`). Entries for tiers B and C, one per (file,
variable) with exact codes. `file` is relative to the country directory and
spelled as the scanner spells it.

```yaml
decisions:
  - file: 2014-15/Data/EACIALI_p1.dta
    variable: s13q03a
    codes: [9999, 9999.9, 9999.900390625]   # exact stored values, never ranges
    meaning: unknown            # refusal | unknown | skip | missing | other: <text>
    tier: B                     # B | C
    evidence:                   # >= 1 required
      - kind: questionnaire     # questionnaire | field-maximum | storage-width
        locator: "EMOP 2014, section 13, s13q03a"  # | mass-point | impossible | issue
        issue: 2020
    when: {variable: ms13q03b, equals: 99}   # optional companion condition (Niger 999)
    pair: {variable: s13q03c, policy: separate-amount}   # quantity <-> amount, §5.3
    served: null                # null (default) = NA; anything else needs Q3
```

**Generated file** (`missing_codes_tier_a.yml`). Rows of (file, variable, code,
meaning, kind, count), written by a generator script
(`scripts/generate_missing_codes.py`, reusing `bench/sentinel_audit/signals`).
A maintainer runs it and commits the output, as `panel_ids.json` is handled
(CLAUDE.md #914): it never gets a Make rule and is never written at read time.
It also records format-defined missing values per file, with counts.

**Loader** (`missing_codes.load(country)`, `lru_cache`d). It raises
`MissingCodeConfigError(Exception)` for:
- an entry without `evidence`;
- an evidence `kind` outside the list, or a `label` evidence in the curated file (label evidence is tier A, and tier A lives only in the generated file);
- a `tier` or `meaning` outside the vocabulary (frozen, like `sampling.yml`);
- a code range;
- a duplicate (file, variable, code) across the two files;
- a `when:` naming a variable absent from the file;
- `tier: C` with `served:` set.

**Hashing.** Fold `_/missing_codes.yml` and `_/missing_codes_tier_a.yml` into
`Wave._input_hash`, **by name and only when present**. Do not add `.yml` to
`_BUILD_INPUT_SUFFIXES` (CO:1860).

| arm (`bench/sentinel_audit/hash_probe.py`, fresh process each) | `_table_cache_hash` moved | `Wave._input_hash` moved |
|---|---:|---:|
| `.yml` added to `_BUILD_INPUT_SUFFIXES` | **456 / 456** (38 countries) | **1,909 / 1,909** |
| by name, no file present | **0 / 456** | **0 / 1,909** |
| by name, one file in a scratch copy (Albania) | 10 / 456, all Albania | 60 / 1,909, all Albania |

The suffix arm would also make `population.yml`, `sampling.yml`,
`derivations.yml` and `recall.yml` build inputs, which CLAUDE.md forbids. Do
**not** use a `.csv`/`.tsv`/`.json` suffix for the generated table either: any
such file in `_/` silently joins `binp:` (subagent B's Albania `.json` probe
moved 14/14).

### 5.2 Application points

**`get_dataframe(fn, ..., missing_codes=True)`.**
- **Locating the decisions:** it resolves (country, path) from `fn` against `countries_root()`, loads that country's decisions for the file, and decodes **on stored codes before label conversion**.
- **`.dta` order:** read with `convert_categoricals=False`, decode, then apply the label map (`categories_only`). This is what `from_dta` does internally, with the decode inserted between the two steps.
- **Output:** a decoded cell becomes NA, or the declared `served:`. The read files a report keyed (country, file, variable, code, meaning, tier, count).
- **Reach:** this covers every YAML read (LT:2895) and every script read through `get_dataframe` with no per-script edit (1,171 calls). It runs before any visit sum, unit conversion or price, satisfying R4.

Additional rules:
- **Native access stays raw.** `WaveSources.read` and the three `SA` calls pass `missing_codes=False`; so do raw re-reads used as checks (Burkina #2054).
- **The two bypass readers** (§4.5) move onto `get_dataframe`.
- **Tier C** is not decoded; it is counted and flagged.
- **Index roles** are open (Q4): a decoded key would be deleted by `groupby`.
- **Per-cell mask: not through `attrs`.** A mask in `df.attrs` does not survive. Measured: `df_data_grabber` builds a new frame (LT:2903) and returns `attrs == {}`; a two-file `pd.concat` with differing masks returns `{}` (CO:3002). Positions would also go stale after any filter, and `attrs` are serialised into parquets. Sites that need the mask therefore read with `missing_codes=False` and call an explicit helper, `missing_codes.decode(frame, country, file) -> (frame, mask)`, which returns an **index-aligned boolean frame**. The two such sites are a script that must tell a blank from a code (#2076) and the pairing step (§5.3). On the YAML path, `df_data_grabber` would call the helper on its raw frame and translate the mask to output columns through the variable→output map it already holds.

Rejected placements:
- **inside `df_data_grabber` only** — misses scripts;
- **post-read in `grab_data`** — misses scripts and runs after the label conversion;
- **per-script calls** — 1,171 edits and silent omissions.

### 5.3 Pairing amount and quantity

A decoded quantity leaves its amount served. The difficulty is the visit sum:
an amount whose quantity was decoded must not enter the price of another visit
that shares the same (j, u). That is #2020's 238 distorted prices. The fix the
library already uses is Mali's: move the bill onto the currency unit
`u='Value'` before the collapse (C/Mali/2014-15/_/mapping.py:142-147).

`pair.policy` takes one of two values:
- **`keep`** — the amount stays on its row. A NaN quantity already removes the row from unit prices and from kg-factor evidence.
- **`separate-amount`** — Mali's relabel to `u='Value'`.

Units are a table concept, so this step is applied at table grain:
- `grab_data` applies it for YAML tables, using the mask from the helper (§5.2) and the decision's `pair`;
- scripts apply it through `missing_codes.pair(frame, ...)`.

The Burkina #2054 case, withholding an amount and keeping the quantity, is a
decision on the **amount** variable and needs no pairing.

### 5.4 Reporting carrier (copy of `datetime_parse`)

| element | specification |
|---|---|
| ledger and accessor | `_MISSING_CODE_LEDGER[(country, table)]` and the public accessor `missing_code_reports(country=, table=)`. Report fields: wave, file, variable, code, meaning, tier and rows, plus the paired amounts kept |
| stamp | parquet metadata key `lsms_missing_code_audit`, at the L2-wave and L2-country writes |
| `to_parquet` | collects this process's read reports automatically. Only 36 of 666 `to_parquet` scripts pass `datetime_audit=`; an opt-in kwarg would be missed in the same way |
| replay | at both read gates and the `assume_cache_fresh` serve, **filtered to the served waves** |
| parallel waves | `_parallel_waves` relays the ledger |
| exclusions | replay and accessor go in `_EXCLUDED_CALLABLES`, the ledger in `_EXCLUDED_CONSTANTS` |
| summary | `df.attrs['missing_codes']` (counts by meaning and tier), plus one `feature._ATTRS_CARRIERS` entry |
| warnings | tiers A and B are counted silently. Tier C warns `SuspectCodeWarning` |
| strict lever | its own, `LSMS_CODES_STRICT=1` → `SuspectCodeError(Exception)` |

### 5.5 Migration of the existing fixes

| fix | today | after | identical? |
|---|---|---|---|
| #2020 Mali `s13q03a/04a/05a` | `isin([9999., 9999.9, f32])` in the hook (mapping.py:126-134) | tier B, `pair: separate-amount` | **no**: eligibility (§4.5) |
| #1594 Mali `s13q03c` 99,999,999 | mask in the hook (mapping.py:135-141) | tier B | yes |
| #2054 Burkina panel `s07bq08` 9999 | re-derive with the field masked (mapping.py:143-161) | tier B on the amount; the check re-read opts out | to measure |
| #2058 Burkina `s12q07` 9999 | `mapping: {9999: null}` (data_info.yml:344-348) | tier B | yes |
| #2073 Niger `MS01Q06A` | `mapping:` NSP/Manquant/98/99 → null (data_info.yml:93-102) | 98 and 99 become tier A (exact labels). "95 ans & plus"→95 stays a `mapping:`; it is a top code, not missing | yes |
| #2076 Mali `s01q04a`, Niger `MS01Q06A` | `.replace([98, 99], pd.NA)` in scripts | same tier-A rows; Niger reads the mask to keep blank → False | yes, with the mask |
| #2074/#2077 FIES | label-keyed boolean recode | not a code decode, but its labels are tier A, so a default-on decode would hand it NA instead of the label | **to measure** |
| others | niger.py:538-561 (conditional), :2229-2236, :2373-2380; Niger 2011-12 `crop_production.py:52-57`; Mali hours `people_last7days.py:107`; CIV `stata_missing_map` | tier B entries; `when:` for Niger 999 | to measure |

Verification is the same in each case:
- `assert_frame_equal` against the current build, cold;
- the existing GH tests unchanged;
- Mali and Niger diffs named row by row.

### 5.6 Acquisition hook (R5)

In `add_wave` after DA:3217-3219, and in `populate_and_push` after
DA:2514-2518, before any push:
1. Run the scanner's `readers`/`signals` over the newly landed files.
2. Write a review artifact under the user cache dir (like `provenance_review/`). Tier-A rows go in a proposed generated table; B and C candidates go on a suspect list with field maximum, storage width and mass-point evidence.
3. Print a summary.

The hook does not edit config: a maintainer regenerates and commits the table.
Before it can supply tier-B evidence, the scanner needs a per-field `max`, `sum`
and top mass points. It records none today.

### 5.7 Cache cost

- **Landing the decode** moves every `build_transforms_fingerprint`, so all L2-country and L2-wave hashes move. That is a **corpus-wide cold re-warm**: any edit to `get_dataframe` does this (CLAUDE.md Site R, 37/37). Bundle it with the first batch of decisions.
- **Landing the by-name hash** moves 0 hashes. The probe wrapped `Wave._input_hash` at runtime, so it measures the *content* effect. The *source* edit moves no fingerprint because `Wave._input_hash` is in `_build_registry._EXCLUDED_CALLABLES` (`_build_registry.py:125`). Either way it lands inside the `get_dataframe` re-warm.
- **Each later edit** to a country's decision files re-warms **that country's** tables and nothing else (measured: Albania 10/10, 60/60). It is no finer than per country, for the same reason a `mapping.py` edit is not (CLAUDE.md PR #900 note).
- **Report, replay and accessor** move nothing if excluded as in §5.4.

### 5.8 Prioritisation (R6)

Rank served columns by the candidate mass's share of the column's served
total. Computing that needs the scanner extension in §5.6 (field sums), joined
to `WaveSources.uses`; it needs no build. An interim queue by candidate mass
(Σ|code|×n, codes ≥ 900, precision aliases excluded) over the 216 YAML-read
fields that carry one:
- Mali 2018-19/2021-22 GPS −999999999 (labelled, so tier A);
- Niger 2014-15 assets `MS07Q05/06` 9,999,999,999;
- Niger 2011-12 assets `ms07q05/06`;
- Burkina 2014 assets `pm4/pm5`;
- EHCVM roster birth-year 9999 (`s01q03a/b`, six countries);
- Guatemala `p14a05` 999,999 (#2061).

Several of these are already masked downstream (Mali `s13q03c`; Niger 2011-12
food values in niger.py). The queue has to subtract the fields covered by the
migration census in §5.5. Legacy system missing on script reads (26 columns)
does **not** enter the queue: `get_dataframe` already returns it as NaN (§4.4).

## §6 Open questions for the human

1. **Tier A beyond the screen.** 8,150 raw-exact label rows (2.68M cells, 30 countries) sit on codes outside `9+[789]`, for example code 5 = "Don't know". *Options:* screen only, or any labelled code. *Recommend:* any code, reported separately. R3's tier A names the label, not the screen.
2. **Vocabulary.**
   - Do the proposed closed list and echo rule (§4.3) stand?
   - Should bare `na`, `nr`/`NR`, `NV`, `missing year/date` and "si NC écrivez 9999" go to tier B?
   - A compound label ("Don't know/Refused", 342 cells) yields two meanings, but an entry has one `meaning`. Allow a list, or a `mixed` meaning?
   - *Recommend:* yes to both questions above; allow a list of meanings.
3. **Nonresponse labels served as values.**
   - 89 mappings serve `Non-concerné`→False (75), `Manquant`→False (10) or →Other (4). R2 says the value becomes missing.
   - *Options:* (a) NA everywhere; (b) allow `served:` as a tier-B decision with questionnaire evidence.
   - *Recommend:* (b) for `s14q04*` `Non-concerné`, which means "not affected", a substantive answer; (a) for `Manquant`.
4. **Decoded index keys** (`u`, `j`, `plot_id`). *Options:* NA, deleted at the first `groupby`; or the table's existing sentinel (`Unknown`, GH #842), counted. *Recommend:* the sentinel.
5. **Blank versus code, and pairing.** *Options:* a per-cell mask in `attrs` (§5.2), or an explicit helper on opted-out reads. *Recommend:* the mask, with the helper for edge cases.
6. **Tier A at read time.** *Options:* consult the committed generated table, or recompute from labels. *Recommend:* the table, which is reviewable and stable across reader changes; regenerate it on acquisition.
7. **Mali eligibility.** Accept the served change that comes from decoding before eligibility (§4.5)? It will be measured in phase 2 before landing.
8. **Format-defined values** are already NaN but uncounted (Stata tags 154 YAML columns; legacy 2**333 replaced only by CO:2993-3000). Count them through the same report and retire CO:2993-3000 into tier A? *Recommend:* yes.
9. **Privacy.** The label-text CSV stays private under `$SUE_OUT`; the committed generated table carries meanings and counts, not label text. This ledger already quotes about 20 short label strings as examples, and `yaml_mappings.json` repeats keys already in committed YAML. Agreed?
10. **Lever name** `LSMS_CODES_STRICT` (tier C only)?

---
### Phase 3 — verification (phase 1 artefacts only)

- `signals._code_digits`/`_screen` — OK (§3, R1): keeps every 16 December token and the 7/8/9 distinction; joins shared single-precision values; tests in `tests/test_native_sentinel_audit.py`.
- `scan.merge`/`--shard`, `readers` label merge — OK (§4.1): sharded merge is byte-identical to unsharded (test); the rescan reproduces RESULTS.md.
- `fetch.py` — OK (§2, REUSE): `_ensure_dvc_pulled` only, no `dvc` CLI, private data root.
- `census.py` — REUSE of `source_access._providers`/`_provider_columns` and `signals._hint`; `proposed_kinds` is a proposal, not library code.
- `hash_probe.py` — OK (§5.7): monkeypatch in-process, config only.
- No library code changed in this phase.

---
## §7 Phase 2: the served-role reading against the corpus (2026-12-17, STOPPED)

The rulings (issue 1983, comment 7826866034) say: decode a tier-A code only where it reaches a table as a number. The coordinator's operational reading decides by the SERVED column's role. A column declared numeric (`data_scheme.yml`, else the canonical `data_info.yml`), or one read code-preserving, is decoded. A categorical or string column keeps the label. The coordinator asked: "If this reading breaks on real cases, stop and tell me rather than improvising." It breaks on the script path, so no decode was written. The measurement can be re-run with `bench/sentinel_audit/role_probe.py`; it reads the private candidates CSV and `census.py sites` output.

### 7.1 YAML path: the reading decides only the numeric rows

Observed tier-A rows, split by the declared type of each YAML output the variable feeds. There are 422 output rows in all. A variable that feeds two outputs is counted twice.

| served type | rows | cells | what the reading does |
|---|---:|---:|---|
| int | 75 | 169,433 | Decode. Of the int cells, 166,463 are `household_roster.Age`: birth month or year operands (EHCVM `s01q03b` 9999 "Ne sait pas", Uganda `h2q9b` 98/99 DK), read as labels into a mixed column. **Whether the decode moves served `Age` is unmeasured.** The rest are `shocks.Month` (2,039), `subjective_well_being.Own Step` (715) and `FIES_score` (216) |
| float | 10 | 444 | Decode: assets `Value`/`Age`/`Purchase Price` and GPS |
| str | 25 | 1,387 | Keep: `Educational Attainment`, `HowCoped*` and housing |
| bool | 302 | 6,596 | **No arm.** A bool cannot keep a label, so the existing mapping decides. Today a "Refus"/"NSP"/"Don't know" is served three ways: as NA by an explicit `None` mapping (Benin, Burkina, CotedIvoire, Senegal, Togo); as NA by a formatting function (GhanaLSS, Guinea-Bissau); or passed through unmapped by `f.get(x, x)` (LT:2881), leaving the dtype enforcement to decide, which was read and not measured (Malawi, Mali, Niger, Benin, CotedIvoire). Separately, Mali and Niger `shocks` map `Manquant` to `False` (797 cells), which ruling 3 covers |
| undeclared | 10 | 793 | **No arm.** One row is Mali 2014-15 `household_roster.MonthsSpent` (`s01q11` 99 "Manquant", 350 cells). It is a served numeric column with no type in `Mali/_/data_scheme.yml` or the canonical file; its formatter, `mali.py:94`, already returns NA. The other nine are Niger 2011-12 `food_acquired` hook intermediates, covered in §7.2 |

So the reading decides 85 rows (169,877 cells, decode) and 25 rows (1,387 cells, keep). It says nothing about the remaining 312 rows (7,389 cells).

- No tier-A row sits on a YAML index variable.
- No tier-A row sits inside any of the 41 YAML `datetime:` specs, and none is a date operand in the 27 scripts that call `parse_datetime`. Mali `s1cq11b` 99 is already admitted as missing by `Mali/_/eaci_crop_month.py:13`.
- 23 (file, variable) pairs feed both a bool item and the int `FIES_score`. They are GhanaLSS 2016-17 `s9cq1`–`4` and `6`–`8` (seven variables; `s9cq5` has no observed row) and Malawi `hh_t13`–`20` across waves. GhanaLSS's formatter serves "Don't know"/"Refused" as NA in both outputs (`GhanaLSS/2016-17/_/mapping.py:50-60`); Malawi's was not read. A frame-level decode cannot say "decode for one output, keep for the other".

### 7.2 Code-preserving reads: "decode" deletes categories

Everything in this subsection was **read in the code, not built or probed**.

| case | read | served | effect of decoding |
|---|---|---|---|
| Malawi `crop_production` **index level** `condition`, from `ag_g13c` / `ag_i02c` / `ag_q02c` code 3 "NOT APPLICABLE" | script, `convert_categoricals=False` (e.g. `Malawi/2019-20/_/crop_production.py:89-105`) | `_crop_conditions` (`malawi.py:1211-1232`, table `harmonize_crop_condition`, `categorical_mapping.org:725-749`) serves `shell_not_applicable`, a substantive answer meaning the crop has no shell | Q4 turns it into `unknown_condition`. That is 25,354 harvest source cells and 8,577 sale source cells, a category deletion on an index level. The label is not nonresponse here: see §7.5 |
| Nigeria `interview_date.InterviewResult`, declared `str` (`Nigeria/_/data_scheme.yml:66`) | script, W3 `saq22a` codes (`Nigeria/2015-16/_/interview_date.py:40-42,51-53`) | `response_status_label` maps 4 to `Refused` (`nigeria.py:4082-4107`) | NA instead of `Refused` for the source's 29 PP and 11 PH rows |
| Niger 2011-12 `food_acquired` `U03`–`U05` 99 "manquant" (249 cells), undeclared hook intermediates | **YAML**, `converted_categoricals: false` | `_ecvma_source` reads `unit.eq(99)` as the corroboration that a `Q` value of 999 is missing (`niger.py:553-556`) | If U is decoded first, those 999 quantities are served. Every decode rule must therefore read the RAW frame, as a single pass |

The converse also holds. Some script reads must be decoded, and no type declaration identifies them. All of the following are numeric, code-preserving and already masked by hand, so decoding them is a migration. Identical served values are expected but not yet measured.
- Mali 2014-15 `food_coping` `s17q02a`–`e` (9 "Manquant", 759 cells; `food_coping.py:56-58`).
- Mali 2014-15 `people_last7days` hours (`_HRS_SENTINELS`, `people_last7days.py:107`). Its yes/no `_dummy` already serves 9 as NA (`people_last7days.py:58-65`).
- Niger 2011-12 `people_last7days` `ms04q29`–`31`/`55`–`57` (`people_last7days.py:70-75,136`).

### 7.3 Options, sized on the script side

The table counts observed tier-A rows read by scripts, by the number of the variable's value labels that are NOT nonresponse. Variable level means the script names the variable. File level means the script reads the file but does not name the variable; this is an upper bound, and a decode inside `get_dataframe` reaches it frame-wide.

| site | non-nonresponse labels | code-preserving: no | code-preserving: yes |
|---|---|---:|---:|
| variable level | 0 | 9 rows / 18,517 cells | 19 / 3,315 |
| variable level | 1 | 5 / 1,639 | 0 / 0 |
| variable level | 2 | 8 / 2,217 | 32 / 34,325 |
| variable level | 3+ | 56 / 58,727 | 17 / 2,025 |
| file level | 0 | 98 / 61,456 | 128 / 145,536 |
| file level | 1 | 4 / 66,299 | 9 / 964 |
| file level | 2 | 324 / 561,936 | 342 / 82,322 |
| file level | 3+ | 363 / 230,562 | 334 / 144,521 |

**(a) The reading as written.** It decodes every code-preserving read, and so deletes the categories in §7.2.

**(b) A dictionary-intrinsic rule for scripts.** Decode only a variable whose whole value-label set is nonresponse (the rows with 0 non-nonresponse labels), whatever the read mode. On a label read such a variable arrives as the "code in disguise" mixed column.
- **Rows covered:** 28 rows (21,832 cells) at variable level and 226 rows (207k cells) at file level. Every one of the 254 was inspected by variable label. Each is a year, day, month, count, hours, minutes, amount, distance, or person line or ID number. There is one exception: CotedIvoire 2021-22 `s01q32` (mother's education) is a category whose only labels are the Stata tags `.n`/`.a`. Those tags are NaN in every read already, so they are counted, not decoded, and nothing changes. Albania `M17_Q05`, "year became owner", uses code 0 for "Don't know".
- **Label comparisons:** these variables cross the scripts' label-string comparisons only where the label is already served as NA: `mali.py:69-114,389`, `eaci_crop_month.py:13` (`text.isna()` is in the test) and `food_coping.py:56-58`. For the per-variable comparison sites of the #2076 kind, (b) keeps a raw read available via `missing_codes=False`.
- **Risk:** a category can be deleted only if a script serves the nonresponse label of such a variable as a category. No case was found.
- **Under-decoding (counted, not served):**
  - yes/no/nonresponse questions (2 non-nonresponse labels: 40 rows / 36,542 cells at variable level, e.g. Mali `s04q01`–`03`, whose `_dummy` already serves NA);
  - Nigeria date-of-birth parts with one non-nonresponse label (5 rows / 1,639 cells);
  - birth months labelled 1–12 on script reads;
  - Uganda planting month 99.

  As far as was read, all of these are already NA downstream (`_dummy`, `age_handler`, `parse_datetime` out-of-range). That was read, not measured.

**(c) Per-read opt-in.** A script decodes nothing unless it names the variables. This changes nothing by default.

### 7.4 Consequences for §5 whichever option is chosen

- **§5.2's blanket default-on decode in `get_dataframe` does not fit.** The served role is known only in `df_data_grabber`/`grab_data` (YAML outputs), so the decode has to run per output column there. The script path needs (b) or (c).
- **A role taken from declared types makes the L2-wave parquet depend on two files that `Wave._input_hash` does not hash.** This was read in the code, not probed. Those files are `data_scheme.yml` (the country tier hashes it as `cscheme=`, CO:6224, and nothing in CO:2190-2330 names it) and the canonical `lsms_library/data_info.yml` (named by no hash site). There are two fixes:
  - Hash both. An edit then re-warms every wave of that country, or of the corpus for the canonical file.
  - **Recommended:** freeze each (file, variable, output) role in the generated `_/missing_codes_tier_a.yml`, which is already hashed by name, with a drift test against the declarations.
- **Independent of this fork:** the loader with its evidence refusal, by-name hashing, the reporting carrier, the tier-A generator (apart from the role column), and the 2c scanner extension.

### 7.5 A fourth question: is `skip` decoded automatically?

Proposed tier-A rows by meaning (all rows / observed rows / cells):

| meaning | all | observed | cells |
|---|---:|---:|---:|
| unknown | 7,109 | 3,519 | 2,497,634 |
| skip | 1,492 | 1,195 | 840,899 |
| missing | 3,574 | 1,796 | 373,713 |
| unknown+missing | 11 | 11 | 47,991 |
| refusal | 9,422 | 559 | 16,502 |
| other compounds | 13 | 7 | 331 |

`skip` ("not applicable", "n/a", "no aplica", "non concerné", "sans objet") is substantive in at least two places: Malawi S/U code 3 (the crop has no shell) and EHCVM shocks `Non-concerné` (ruling 3). In a numeric column a skip still means "no number", so the numbers-only rule makes this matter only under (a). The question is still worth answering before the generated table is written: should `skip` go into tier A, or only into tier B?


## §8 Phase 2 resumed under option (b) (coordinator decision, 2026-12-17)

Rule (b): a variable is decoded only when every one of its value labels is a
nonresponse label.  The verdict is frozen per (file, variable) as `role:` in
the generated `countries/{C}/_/missing_codes_tier_a.yml`.

### 8.1 Does (b) alone reproduce the declared-numeric YAML rows?  No; served values are unaffected

`role_probe.py`: (b) decodes 11 of the 85 declared-numeric YAML rows (918
cells) and misses 74 rows (168,959 cells, 67 (file, variable) pairs).

| miss | cells | served today (base frames, cold) |
|---|---:|---|
| `household_roster.Age` birth month: EHCVM `s01q03b` (9 files with cells), Uganda `h2q9b` (6 waves) | 165,913 | the Age formatter maps the DK month to None and uses the reported age |
| `shocks.Month` `s14bq03a`, Burkina Faso 2021-22 (both subsamples) | 2,039 | NA, already in the L2 parquet: served 2,039 NA of 24,011 |
| `subjective_well_being.Own Step` `s20(a)q05`, EHCVM | 715 | the label string `Ne sait pas` is IN the L2 parquet (Benin 2018-19 58, Mali 54, Niger 83); the read-time Int64 cast makes it NA and the one-column row is dropped |
| `food_security.FIES_score` (GhanaLSS `s9cq*`, Malawi `hh_t13`-`20`) | 216 | the formatter counts Yes only, so DK and NA score alike |
| Mali 2014-15 `s01q04a` (Age) | 73 | NA at build (73 NA in the L2 wave parquet) |
| Niger 2014-15 `MS01Q06A` (Age) | 3 | YAML mapping to null |

The served-today column is MEASURED for the effect (the decode arm below changes 0 cells) and READ for the mechanism (one Mali Age comment, the L2 parquets; Malawi's `fies_score` was not read).  Measured with `bench/sentinel_audit/decode_sim.py`: three cold arms, base /
(b) / (b) plus all 67 missed variables, 60 tables in the 35 countries that
build (`run_decode_sim.sh`, commit 92d97fc1e).  **Both decode arms serve 0
changed cells in all 60 tables.**  Every masked count equals the census count
per variable, with two explained exceptions: CotedIvoire 2018-19 `s20q05`
(78) is already NA as read, and Mali 2014-15 `s01q04a` is read twice.
Positive control, end to end: masking an ordinary value moves exactly the
served cells that hold it (Mali 2014-15 Age 30: 815 cells; Benin 2018-19
Own Step 2: 5,069 rows).  Consequence: under (b) the 168,959 missed cells
stay outside the missing-code report, served missing by per-wave code.
Script-path tables reading (b) variables are not in these 60 and wait for 2d.

### 8.2 Hashes (measured)

`hash_probe_schema.json`, `hash_probe_byname.json`: a `data_scheme.yml`
retype moves `Country._table_cache_hash` only (10/456, all Albania) and no
`Wave._input_hash` (0/1,909 non-None of 1,927); a canonical `data_info.yml`
retype moves nothing.  The by-name fold moves nothing without a file and,
with one file in Nigeria, all 21 Nigeria tables and 210 waves and nothing
else.

### 8.3 Age

Served `household_roster.Age` moves 0 rows in all 35 countries, under (b)
and under (b) plus the 67 missed variables.  Ages 97-99 are served in 30
countries (GhanaLSS 149 at 99, Uganda 134); neither arm touches them.  They are unadjudicated tier-B/C candidates for the 2c mass-point output.

### 8.4 `skip` inside (b)

34 skip rows, 32 observed, 6,877 cells, none a served substantive category.
Borderline: Niger `s01q20a1` 9997 `Non concerné` (arrival date; read by a
script, not named by a table).  The generator, which reads every dictionary
whole, finds the same 6,869 decode variables as the census (0 extra), so the
count holds on full dictionaries.

### 8.5 Niger 2011-12

Under (b) the units `ms13q0Xb` (15 labels) are `keep` and never decoded, so
no unit key becomes `Unknown`.  The quantities `ms13q0Xa` 99999 `non déclaré`
(sole label) are `decode`: arm (b) masked 92/54/48 cells and served
`food_acquired` unchanged.  Unit 99 `manquant` (249 cells as read) is
already served `Unknown` by the country `u` table (GH #842; 11,432 `Unknown`
rows in 2011-12, NaN units included).  So ruling 4 (an index key becomes
`Unknown`) cannot fire through tier A for any index variable that also
carries answer labels: under (b) every such variable is `keep`.  Coordinator (2026-12-17): not a gap.  Under (b) an index variable with
answer labels is categorical, so ruling 2 keeps its label.  The Q4 decision
(a decoded index key becomes `Unknown`, counted) now applies only to tier-B
decisions on index keys.
999-with-unit-99 is unlabelled tier B: a
`when: {variable: ms13q0Xb, equals: 99}` decision on raw codes, landing with
the decode, with the 999+99 masked / 999+other kept test.

### 8.6 Cache cost of the generated tables

Committing the 31 tables (97700ba4f) moves every table hash (409/456) and
every non-None wave hash (1,848/1,909) of those 31 countries and nothing
else: a cold re-warm of 31 countries at merge, and again whenever the phrase
list or the generator changes their output.  China's table (11 unreadable
files, no entries) moves China's hashes for nothing until the generator
reads those files through the scanner's duplicate-name and strL routes.

### 8.7 Open before the decode

* CotedIvoire 2018-19 `s20q05`: 78 labelled code-5 cells are NA as read.
  Something in the read path nulls a labelled value; find it, since the
  decode sits at the same point and must count those cells.
* The report carrier is module-only (ledger, accessor, encode/decode,
  replay).  The parquet stamp, the read-gate replay, `_ATTRS_CARRIERS` and
  the `_EXCLUDED_*` entries land with the decode, a corpus-wide re-warm.
* The 12 unreadable files: "no hinted or in-screen label" (scanner), not
  "no tier-A label".

### 8.8 Already NA downstream, not counted by the missing-code report

Item 1 accepted (coordinator, 2026-12-17): one application point,
`get_dataframe`.  The 74 declared-numeric YAML rows that (b) does not decode
are served missing today by other means, and the missing-code report does not
count them:

| rows | cells | mechanism |
|---|---:|---|
| Age birth month: EHCVM `s01q03b` (9 files with cells), Uganda `h2q9b` (6 waves) | 165,913 | the country Age formatter: a DK month misses the month map, the DOB is not used, and Age comes from the reported age |
| `shocks.Month` `s14bq03a`, Burkina Faso 2021-22 Cross_Section and Panel | 2,039 | NA at build: the L2-wave parquet holds Int64 with the DK months NA |
| `subjective_well_being.Own Step` `s20q05`/`s20aq05`, EHCVM | 715 | a `Ne sait pas: null` YAML mapping where the wave has one; elsewhere (Benin 2018-19, Mali, Niger) the label string reaches the L2 parquet, the read-time Int64 cast makes it NA, and the one-column row is dropped; CotedIvoire 2018-19 (78) is Stata extended missing `.b` (§8.9) |
| `food_security.FIES_score` (GhanaLSS 2016-17 `s9cq1`-`8`; Malawi 2016-17, 2019-20 `hh_t13`-`20`) | 216 | the score counts Yes answers only, so DK, Refused and NA score alike (GhanaLSS `mapping.py` read; Malawi's `fies_score` not read) |
| Mali 2014-15 `s01q04a` (Age) | 73 | NA at build (73 NA in the L2-wave parquet) |
| Niger 2014-15 `MS01Q06A` (Age) | 3 | YAML `mapping:` to null (#2073) |

### 8.9 CotedIvoire 2018-19 `s20q05`: not a reader defect

The 78 cells are not code 5.  pyreadstat with `user_missing=True` shows the
answer stored as Stata extended missing `.b` (78 cells), labelled `Ne Sait
Pas`; code 5 (`Ne sait pas`) is in the dictionary and holds no cell.  pandas
reads `.b` as NaN, as it reads every extended missing, so every read already
serves these cells missing.  It is format-defined missing (ruling: counted),
not lost data.  The other two NA cells are system missing `.` (pandas with
`convert_missing=True`: `.b` 78, `.` 2).

## §9 Phase 2: the decode and the migrations (2a, 2b)

### 9.1 Where the decode runs, and what differs from §5.2

`local_tools.get_dataframe` calls `missing_codes.apply_on_read` after the
read, on the frame it returns (`missing_codes=False` opts out; so does a
read inside `missing_codes.native()`).  §5.2 placed it *before* label
conversion.  It runs after, and matches a tier-A code either as the number
(code-preserving reads) or as its label text (label-converting reads).
Under (b) the result is the same: a decode variable has only tier-A labels,
so its label text is exactly the set of codes being decoded.  A `when:`
condition is evaluated on the raw frame; in label mode it resolves the
condition's code through the variable's tier-A `keep` entry, and raises
`MissingCodeConfigError` if it cannot.

Two readers bypass `get_dataframe`: Malawi `read_module_d_columns`
(pyreadstat on a temporary copy; it now calls `apply_on_read` itself) and
GhanaLSS `load_large_dta` (no caller in the tree).

**Format-defined missing is not counted at the read.**  pandas serves
Stata `.a`-`.z` and SPSS user-missing as NaN before the decode sees them
(§8.9).  They are counted in the generated census, not in the per-read
report.

### 9.2 Reports and their scope

* A read inside a Wave build files under `(country, table, wave)`; a read
  in a generated table method under `(country, table)`; any other read
  under table `None`.
* A read in a country or wave **script** (a `make` subprocess) is held
  in-process and stamped into every parquet that script writes (claims do
  not consume: a script writing two tables stamps both).  The stamp is
  replayed at every wave-tier and country-tier read, filtered to the
  requested waves; a report whose wave is not a `Country.waves` entry (a
  multi-round folder) is never filtered out.
* `df.attrs['missing_codes']` is a summary, `scope: 'source files read'`:
  cells decoded in the files the build read, not cells of the served frame.
  A decoded cell in a column the table does not keep is counted.  It rides
  `Feature()` through `_ATTRS_CARRIERS`.
* A derived table carries its source's summary: the three food tables
  `food_acquired`'s, `household_characteristics` the roster's.
* `derivation_inputs` read natively: they return the survey's stored value,
  which is what they are for.

### 9.3 Migrations (2b)

Moved into `_/missing_codes.yml` (tier B, decisions with `meaning`,
`evidence`), the hook or YAML mask removed:

| country | fields | issue | was |
|---|---|---|---|
| Mali 2014-15 | `s13q03a/04a/05a` 9999, 9999.9 (and its float32 alias); `s13q03c` 99,999,999 | #2020, #1594 | masks in `2014-15/_/mapping.py` |
| Burkina 2021-22 | panel `s07bq08` 9,999 | #2054 | `_panel_expenditure` replay in `mapping.py` |
| Burkina 2021-22 | `s12q07` 9,999, both components | #2058 | `mapping: {9999: null}` on `Age` |
| Niger 2011-12 | `ms13q03a/04a/05a` 999 when unit 99 (P2), 9,999 (P1, P2); amounts 999,999 (P1), 9,999,999 (P2) | #1997 | masks in `niger.py` `_ecvma_source` |
| Niger 2014-15 | `MS12Q03C/04C` 99,999,999; `MS12Q05A` 9,999 | #1997 | same |

Mali's bill-only relabel to `u='Value'` is `missing_codes.separate_amount`,
the `pair: separate-amount` policy.

**Not migrated, by rule:** #2073 (Niger `MS01Q06A`), #2076 and FIES.  Their
variables carry answer labels besides the code, so under (b) they are
`keep`; their YAML mappings stay.

**Not migrated, queued with reasons:**
* `niger.py` community prices (#1088): the code is mixed with a `qty > 0`
  rule in one mask.
* Niger 2011-12 `crop_production.py` (#865): codes inside a unit
  reconciliation.
* Mali `people_last7days.py` hours: a range rule, not a code.
* CotedIvoire `stata_missing_map`: format tags, already NaN at the read.

### 9.4 A changed rule: Mali #1594 stream eligibility

The Mali hook keeps a contribution row if its quantity or its amount is
positive.  #1594's ruling (Mali `CONTENTS.org`, "keep original contribution
eligibility ... a sentinel-only value does not silently remove its raw
contribution row") relied on the hook seeing the raw code.  With the decode
at the read the hook sees NA, so a row whose only positive field was a
code is no longer selected.  Niger's line selection (a positive Q or V)
changes the same way.

Measured (§10): 178 Mali stream lines lose eligibility.  157 carried no
value after the old masks and were dropped by the finalizer before and
after, so the #1594 code-only amounts change no served row.  21 are #2020
coded purchase quantities with an observed zero amount, served before as
`u='Value'`, `Expenditure` 0; they are the corpus's only served change.
Niger's selection changes no served row.  Keeping the 21 is a decision
for the coordinator; a hook rule "a zero amount on a stated unit with no
quantity is a line" restores them exactly (no other Mali 2014-15 line has
a blank quantity, a zero amount and a unit: 381 zero-amount lines with a
blank quantity all lack a unit).  **Implemented after the ruling of
2026-12-18 (§11): the 21 are kept.**


## §10 Phase 2d: corpus verification (coordinator go, 2026-12-17)

### 10.1 Arms

Base `c7ea2da23` (development) and head `0601d8f5c` (the decode, the 31
tier-A tables, the migrations and the stamp fixes; `4f8da0fda`, after it,
changes attrs, one warning's stacklevel, file encodings and tests, and is
checked on six countries in 10.2; `df0963704` changes only
`tests/conftest.py` and documents), each built cold in its
own private data root on one Savio node, serial builds
(`LSMS_BUILD_WORKERS=1`), sharing one L1 blob cache.  Every table every
country declares, including the derived ones: 38 countries, 547
`(country, table)` cells.  A frame per cell, its attrs and its missing-code
reports are kept under `sue-compute/out/sue1983-{base-c7ea2da,head-0601d8f}`.

### 10.2 Served changes

| cells | result |
|---|---:|
| identical (index, columns, dtypes, values) | 527 |
| no frame on either side, same error both sides (Armenia 2, Nepal 11, Peru 6) | 19 |
| changed | 1 |

The one change is Mali `food_acquired`: 427,228 -> 427,207 rows, 21
removed, none added, no value changed on a common row, no dtype changed.
Column totals are unchanged (`Expenditure` 339,325,630.16; `Quantity`
2,725,929.21; `Quantity_kg` 218,084.41); `Expenditure` non-null falls by
21 (the zeros).  Every other Mali table is identical, the derived food
tables included (`food_expenditures` 90,885 rows both sides).  The
earlier head `0eccfde04` gave the same single change, row for row.

At `4f8da0fda` six countries were rebuilt cold (Mali, Niger, Burkina
Faso, Nigeria, Tanzania, Malawi; 146 cells): every frame and every report
is identical to `0601d8f5c`.  Only attrs move: `food_quantities` (Mali,
Niger, Burkina) and `household_characteristics` (Mali, Niger, Nigeria,
Malawi) now carry the summary their source carries, which those two
derived paths had dropped.

### 10.3 Migrations: identity

* **Niger** (2011-12, 2014-15) and **Burkina Faso** (2021-22 `s07bq08`,
  `s12q07`): every table identical to base.
* **Mali #1594** (code-only amounts): served-identical.  The lines it
  stops selecting carried no value after the old mask; base dropped them
  in the finalizer too.
* **Mali #2020**: the 21 rows above.  All are 2014-15, `s='purchased'`,
  `u='Value'`, `Expenditure` 0, a coded quantity, decoded at the read:

The 21 rows, by item, without household identifiers (issue #1983; the
test pins them by count, item and one SHA-256 of the sorted keys).  They
come from 15 households.

| item `j` | unit recorded | raw quantity | visit | rows |
|---|---|---:|---:|---:|
| Arachide | Kg | 9999.9 | 1 | 1 |
| Autres produits alimentaires | Autre | 9999.9 | 1 | 1 |
| Beurre de karité | Kg | 9999.9 | 1 | 1 |
| Bonbon | Paquet | 9999.9 | 1 | 1 |
| Citron | Unité | 9999 | 1 | 1 |
| Concentré de tomate | Boîte | 9999.9 | 1 | 1 |
| Farine de blé | Kg | 9999 | 1 | 1 |
| Feuilles de baobab | Autre | 9999 | 1 | 1 |
| Feuilles de baobab | Tas | 9999.9 | 2 | 1 |
| Gombo | Tas | 9999.9 | 1 | 1 |
| Lait caillé | Litre | 9999 | 2 | 1 |
| Lait frais | Litre | 9999 | 2 | 1 |
| Mil | Kg | 9999.9 | 1 | 3 |
| Noix de cola | Autre | 9999.9 | 1 | 1 |
| Oignon | Tas | 9999.9 | 1 | 1 |
| Piment | Autre | 9999.9 | 1 | 1 |
| Pâte d'arachide | Kg | 9999.9 | 1 | 1 |
| Riz | Kg | 9999.9 | 1 | 1 |
| Sel | Autre | 9999.9 | 1 | 1 |

Why, line by line (178 stream lines no longer selected, base 156,676 ->
head 156,498): visit 1 inkind 12 and produced 58, visit 2 inkind 19 and
produced 37 (a coded quantity with no amount); purchased: #1594 code-only
amount 1 + 16, both fields coded 14, #2020 zero bill 18 + 3.  Only the
last 21 were ever served.  The option that keeps them is in §9.4; the
maintainer chose it on 2026-12-18, so the branch serves them again (§11).

### 10.4 Reports against the census

Tier-A cells decoded per country, keyed by `(file, variable, code)`, in
files the build read (a file with at least one report), against the
generated census:

| country | census cells (decode entries) | in files the build read | reported |
|---|---:|---:|---:|
| Albania | 7,852 | 3,440 | 3,440 |
| Cambodia | 1,424 | 334 | 334 |
| GhanaAHIES | 16,326 | 16,326 | 16,326 |
| GhanaLSS | 73,652 | 18,457 | 18,457 |
| GhanaSPS | 2,329 | 130 | 130 |
| Iraq | 527 | 527 | 527 |
| Liberia | 6,772 | 1,085 | 1,085 |
| Malawi | 15,515 | 14,610 | 14,610 |
| Mali | 196,928 | 171,173 | 171,173 |
| Niger | 53,831 | 35,997 | 35,997 |
| Nigeria | 40,439 | 31,370 | 31,370 |
| Serbia | 1,625 | 1,596 | 1,596 |
| Tajikistan | 8,027 | 4,340 | 4,340 |
| Tanzania | 4,683 | 2,509 | 2,509 |
| Burkina, Ethiopia, Guatemala, Panama, Serbia and Montenegro | 5,968 | 0 | 0 |
| **total** | **435,898** | **301,894** | **301,894** |

Equal in every country.  Tier B reported: Mali 1,238, Niger 260, Burkina
Faso 28.

**Corrected after the first review (2026-12-18).**  This paragraph used to
end: "The five countries with decode entries and no report hold them only
in files no table reads."  That was false, and the table above was wrong
for the same reason.  The census and the decode both compared codes
exactly, so neither saw a code stored in a float32 column, which cannot
hold 99889988 and stores 99889984.  Serbia and Montenegro 2002
`2002 1 demography.dta` holds 7,666 such cells (`mesecpri` 99, `roddan`
3,898, `rodmes` 3,669), and `household_roster` and `cluster_features`
read that file (`2002/_/data_info.yml`).  The 5,968 census cells of the
row above were also mis-summed as 6,968; the total was right.

Re-derived at `23afd2fc9`, which decodes in the column's own precision.
The check is independent of the build: for every file with a `decode`
entry, it greps the file name in the country's `*.yml`, `*.py` and
`Makefile` and counts the cells the decode finds in both reads
(`zero_check.py`, output `out/sue1983-zc-23afd2f/zero_check.json`):

| country | files with decode entries | named by a config | cells | cells in named files |
|---|---:|---:|---:|---:|
| Burkina Faso | 8 | 3 | 1,762 | 0 |
| Ethiopia | 1 | 0 | 2,613 | 0 |
| Guatemala | 1 | 0 | 36 | 0 |
| Panama | 2 | 0 | 1,465 | 0 |
| Serbia and Montenegro | 42 | 5 | 8,004 | 7,666 |

So four of the five hold their codes only in files no config names.
Serbia and Montenegro's other 338 cells are in files no config names
(`2002 6 education.dta` 246, all float32; `mop_1_demography.dta` 79;
`mop_6_education.dta` 9; `2003 4 health.dta` 4).  The head build now
reports the 7,666 (`recon_country.py` on the head arm, `sue1983-head17-23afd2f`):
census 435,898 (exact compare), reported 309,560 = 301,894 + 7,666, and
every other country's count unchanged.  The config grep cannot see a path
built at run time; no such path names one of these files today.

Two findings from this check:

* **Fixed (`0601d8f5c`).**  A Country fallback script writes into a private
  directory under `var/` and the parent publishes the frame; a prepared
  Make transaction writes into a private build root.  Neither output was
  stamped, so Nigeria `crop_production`, `plot_inputs` and `anthropometry`
  reported nothing.  At `0eccfde04` the country-level reconciliation was
  short by 574 cells (31,370 decoded against 30,796 reported: the two
  `sect11f` planting files that `crop_production` and `plot_inputs`
  read).  `anthropometry`'s 665 cells did not show there at all, because
  other Nigeria tables report the same `sect1_harvest` keys; only the
  per-table check found them, which is the limit of a country-level
  reconciliation.  `_missing_code_audit_for` now reads the country, wave
  and table from the path's tail.
* **Open, reporting only.**  GhanaSPS 2009-10 `S1D.dta` `s1d_3ii` and
  `sid_3i` are read with labels, and both of their codes (-9, 99) mean
  `unknown`, so a decoded label cannot name its code: 62 and 68 cells
  are reported with `code: None`.  The counts are right.

### 10.5 Agreement: Wave, Country and Feature, warm and cold

Four legs per table with reports, each against the cold Country build:

* **full**: `Country.<t>()` attrs and ledger;
* **wave**: `Country[w].<t>()` ledger against the cold reports labelled
  `w` or `w`'s folder;
* **subset**: `Country.<t>(waves=[w])` attrs against the summary of those
  reports;
* **feature**: `Feature(t)([country]).attrs['missing_codes'][country]`.

Warm (the head root, every country with reports, 74 tables):

| leg | equal |
|---|---:|
| full | 74/74 |
| wave | 395/407 |
| subset | 407/407 |
| feature | 74/74 |

The 12 wave misses are Nigeria `crop_production`, `plot_inputs` and
`anthropometry` at the four W4/W5 rounds: country-only script tables for
which a Wave has no route.  `Country[w].<t>()` serves 0 rows and reads
nothing, so it reports nothing (probed directly: 0 rows, 0 reports,
every round).  The harness now expects no report from a Wave that serves
no rows and reads nothing; re-scored, the leg is 407/407.  A Wave that
serves no rows but builds its folder (Nigeria's second round of a
two-round folder) reports the folder's reads, cold and warm alike.

Cold (a fresh private root per leg and country; Niger, Mali, Burkina Faso,
Nigeria, Tanzania, Malawi):

| leg | equal |
|---|---:|
| wave | 232/232 |
| subset | 232/232 |
| feature | 41/41 |

Two harness corrections, both stated.  Four wave cells are Nigeria rounds
that serve no rows but build their folder (2019Q1 and 2023Q3 `housing`,
2023Q3 `individual_education`, 2024Q1 `plot_features`); they were run
under an interim rule that expected nothing from a zero-row Wave, and
re-scored they report exactly the folder's cold reports.  Four subset
cells, Tanzania `crop_production` 2008-09 to 2014-15, raised
`unsafe linked Make input`: the harness gave each fresh root its L1 as a
symlink to a shared cache, and the prepared-Make guard refuses an input
that resolves outside the live data root.  Rerun in a fresh root whose L1
is a hard-linked copy, all 12 Tanzania subset cells are equal.  That
refusal is the library's guard, not a regression (the same code is on
base: `unsafe linked Make input` occurs once in `c7ea2da23`'s
`country.py`, and `git diff c7ea2da23..HEAD -- lsms_library/country.py`
does not touch it).

Derived tables (`4f8da0fda`, warm, the six-country root of 10.2).  The
legs above skip a table under which no report is filed, so the three
derived food tables and `household_characteristics` were never compared
there.  Checked separately on Mali and Niger: each derived table's
summary against its source's (`food_acquired`, `household_roster`), all
waves, each wave alone and through `Feature`: **48 of 48 equal**.  The
kilogram modes read every wave for a one-wave request (GH #1487); their
summary still equals `food_acquired(waves=[w])`'s, so it describes the
waves served.  Offline, from the cold meta of all six countries, every
derived table's summary equals its source's (or both are absent).

### 10.6 Cache cost

Measured with `bench/sentinel_audit/hash_probe.py`, base `c7ea2da23`
against `b649ddb4e`, config-only:

| hash | moved |
|---|---:|
| `Country._table_cache_hash` | 456 of 456 |
| `Wave._input_hash` (non-None) | 1,909 of 1,909 |
| `build_transforms_fingerprint` | 40 of 40 |

One number: **a full-corpus cold re-warm**, every L2-country and every
L2-wave parquet.  The decode alone forces it (`get_dataframe` is in every
fingerprint, §8.2); the 31 tier-A tables add nothing beyond it at merge,
and afterwards each regeneration of a table moves its own country (§8.6).
Summed serial cold build time: base 7,870 s, head `0eccfde04` 9,420 s,
`0601d8f5c` 14,896 s.  The arms ran at different times on a node other
steps shared (the last beside the test suite), so these are not a
measurement of the decode's cost and are not offered as one.

Not every later edit to the reporting code is free.  Measured
`bc50d7fd2` -> `b649ddb4e`: 456/456, 1,909/1,909 and 40/40 again.  The only
fingerprinted line in that range is the replay call in the prepared-Make
branch, inline in `Country._aggregate_wave_data` (`@build_transform()`, all
tables) beside the grain and date replays, whose `all_waves=` argument
`0eccfde04` changed.  Every other reporting callable is in
`_EXCLUDED_CALLABLES`; moving that call into an excluded helper would make
the next such edit free.  `4f8da0fda` also edits the tier-A and decision
loaders (an explicit UTF-8 encoding), which are reached from
`get_dataframe` and so are fingerprinted: against base it moves nothing
that had not already moved; against `b649ddb4e` it was not measured and
should be assumed to move every hash again.

### 10.7 Tests

The suite the Makefile way (`-n 8 --dist=loadfile`, `LSMS_BUILD_WORKERS=1`,
BLAS pinned), each on a private root:

| run | failed | passed | skipped | xfailed | xpassed |
|---|---:|---:|---:|---:|---:|
| base `c7ea2da23` | 1 | 25,597 | 274 | 8 | 1 |
| head `0601d8f5c` | 28 | 25,655 | 274 | 8 | 1 |
| head `4f8da0fda` | 1 | 25,682 | 274 | 8 | 1 |
| `df0963704`, six-country root | 0 | 23,778 | 2,179 | 8 | 1 |
| `df0963704`, full root, `-n 12` | 0 (8 errors) | 25,675 | 274 | 8 | 1 |
| `df0963704`, full root, `-n 8` | 0 | 25,683 | 274 | 8 | 1 |

The first `df0963704` run used the six-country root of 10.2 by mistake,
so tests gated on a warm cache of the other 32 countries skipped (2,179
against 274).  It is not comparable with the rows above it.  The second
run uses the full root that the earlier head runs used, and `-rs` records
skip reasons.

The `-n 12` run's 8 errors share one cause: the module fixture of
`test_uganda_crop_condition` failed setup with `_UnprovedUgandaCropWave`.
The Uganda 2009-10 `crop_production` Wave parquet it opened after Make did
not carry the current `Wave._input_hash`.  Run alone on the same root
afterwards, the file passes (13 passed) and the parquet is served
unchanged.  The parquet on disk was last written during the suite run,
and eleven other test files build Uganda `crop_production` on that root.
So the evidence is consistent with two workers building the same wave at
once (CLAUDE.md, scrum-master addendum 3b).  Nothing has shown whether
this branch is involved: it adds `config_hash_parts` to `_input_hash` and
the `wave_scope` wrapper to `grab_data`, but `CONTENTS.org`, the only
country file changed since `4f8da0fda`, is outside the hash
(`_ORG_HASH_SKIP`), and at `4f8da0fda` under `-n 8` the same fixture
passed.  The row below repeats the run at `-n 8`, the worker count base
and the earlier heads used; it is clean.  (Followed up in §11: not
reproduced at base or head at `-n 12`, cause not established.)  Collected: 25,966 against base's 25,881, so the branch
adds 85 tests net.

Base's one failure is `test_gh1288...[Alpha-mtime-target]`; it was not
reproduced at any head run.  The 28 at `0601d8f5c` were all
caused by this branch, and `4f8da0fda` fixes them:

* 17 `_finalize_result` tests drive it with a stub Country (a
  `SimpleNamespace`, `_Stub`, `FakeCountry`) that has no `waves`; the
  missing-codes block now reads nothing from the Country unless a report
  was filed for the table.
* The carrier registry pins (`test_feature_attrs_carriers`): the
  `missing_codes` carrier now sits at the end and is named there.
* `test_gh1040`'s warning stacklevel: `wave_scope` adds a frame between
  `grab_data` and its caller, so the degraded-serve warning passes 5.
* `test_gh1831` compares a frame's code with `grab_data.__code__`; it now
  unwraps the decorator.
* `test_gh1136`: `household_characteristics` must carry what the roster
  carries; the roster-derived path now copies the summary (and the test
  files a report of its own, since its roster is invented).
* `test_senegal_1483_s16b` runs `to_parquet`'s source in a namespace that
  lacked the stamp helper.
* `test_windows_portability`: the two YAML loaders now name UTF-8.
* `test_gh323_mali_cartesian`: Mali 2021-22 `s00` grappes 834 and 843
  (24 households) carry the labelled code -999999999 "missing" for both
  coordinates, which the decode reads as missing; 511 of 513 grappes have
  one fix and those two have none (was: all 513 have one distinct value).
  Served-identical: base and head both serve those two grappes in
  `cluster_features` with no coordinates (checked in both arms' frames),
  so the table does not move (10.2).

Locally, the 15 affected files at `4f8da0fda`: 453 passed.

The one failure at `4f8da0fda`,
`test_gh1288_nigeria_nested_roster_source`, was caused by this branch and
depended on test order.  The missing-code ledger is process-wide, keyed by
`(country, table)`, and `attrs['missing_codes']` summarises it.  A report
filed by another test's real Nigeria roster read on the same xdist worker
therefore reached the test's in-process fixture frame but not its
fresh child processes, and the test compares their attrs.  This was
reproduced by filing one report in a test run just before it.  About 25
`gh1288`-family files make the same in-process against child comparison,
so the fix is in `tests/conftest.py`: the autouse fixture that already
clears root-keyed caches between tests (#1432, #1503) now clears the
ledger too.  No test reads the ledger across a module- or class-scoped
fixture.

The same property holds outside tests and is stated, not fixed: the
summary describes every read of `(country, table)` this process has
filed for the waves served, not only this call's.  In one process with
one config tree the two coincide.  A process that repoints
`LSMS_COUNTRIES_ROOT` and rebuilds the same table would carry the first
tree's reports.  The alternative is to scope the summary to the reports
filed during the outermost call, as `outermost_call` already tracks
nesting for Site C.  It is not implemented and is left for a decision.

**Superseded 2026-12-18 (coordinator decision; `a742d3df8`).**  The
summary and the write stamp now describe the Country table call that
served the frame: the outermost generated table method collects the
reports filed while it runs (a ContextVar, shared by nested table calls),
and a worker relays a wave's reports whole.  The `conftest.py` clear is
removed; the pollution reproduction above passes without it (2 passed),
and `tests/test_missing_codes.py` and `test_gh1136_roster_derived_attrs.py`
pin that an earlier call's report reaches neither a frame nor a stamp.
§11 gives the real-data checks.

### 10.7a Incident: writes into the shared cache (not undone)

Two local test runs in this lane (before the `lenv` wrapper that pins a
private `LSMS_DATA_DIR`) wrote 24 parquets built by branch code into the
shared data root `/global/scratch/fsa/fc_jevons/ligon/cache/lsms_library`:
Mali `var/{cluster_features,sample,food_acquired}` and the matching
`2014-15`, `2017-18`, `2018-19`, `2021-22` wave parquets, and Niger
`var/{sample,food_acquired}` with `2011-12`, `2014-15`, `2018-19` and
`2021-22`.  They were not removed (the lane's rules forbid touching that
tree).  Each carries the branch's content hash, so development code
grades them stale and rebuilds them on its next read, and nothing is
served from them by mistake on an ordinary read.  The hazard is
`assume_cache_fresh=True`, which skips the hash: a development reader
using it on Mali or Niger `food_acquired`, `sample` or
`cluster_features` would be served the branch's frames (Mali
`food_acquired` without the 21 rows of 10.3).  The list is in this
lane's tmp directory (`shared_touched.txt`).

**Resolved 2026-12-18.**  With the maintainer's approval the coordinator
deleted exactly the 24 files in `shared_touched.txt` and logged it in the
bulletin.  Nothing built by this branch remains in the shared root.

### 10.8 Tier-B queue, head of it (served frames, head build)

What is still served after the decode, in a non-identifier column of a
non-derived table: a value with the shape of a code (a 9s repdigit, 9..8,
9..7, 8s or 7s, at least 97) that is the column's maximum or at least
999, or a negative in an otherwise non-negative column (17 of the 230).  Ranked by the code's share of the column's served total in its
wave (mass share, not cell share; both are listed).  Nothing here is
decided.  2,568 candidates before the filter, 230
after (`1983-missing-codes-census/tierb_queue.json`).

| # | country | table | column | wave | code | cells | non-null | cell share | mass share | column max | next below |
|---:|---|---|---|---|---:|---:|---:|---:|---:|---:|---:|
| 1 | Niger | assets | Value | 2014-15 | 9,999,999,999 | 2 | 17,267 | 0.0001 | 0.9594 | 9,999,999,999 | 8,800,000 |
| 2 | Niger | assets | Purchase Price | 2014-15 | 9,999,999,999 | 2 | 17,267 | 0.0001 | 0.9340 | 9,999,999,999 | 42,000,000 |
| 3 | Niger | assets | Value | 2011-12 | 99,999,999 | 42 | 19,506 | 0.0022 | 0.8302 | 99,999,999 | 8,500,000 |
| 4 | Burkina_Faso | plot_inputs | Quantity_received_as_gift | 2021-22 | 9,999 | 1 | 277 | 0.0036 | 0.7931 | 9,999 | 120 |
| 5 | Niger | assets | Purchase Price | 2011-12 | 99,999,999 | 42 | 19,506 | 0.0022 | 0.7576 | 99,999,999 | 10,000,000 |
| 6 | Guatemala | assets | Value | 2000 | 999,999 | 138 | 37,995 | 0.0036 | 0.7161 | 999,999 | 260,000 |
| 7 | Malawi | crop_production | Quantity | 2016-17 | 999,999 | 1 | 36,977 | 0.0000 | 0.5345 | 999,999 | 23,000 |
| 8 | Burkina_Faso | assets | Value | 2014 | 9,999,999 | 306 | 50,382 | 0.0061 | 0.5181 | 9,999,999 | 8,000,000 |
| 9 | Niger | plot_inputs | Quantity_purchased | 2011-12 | 999 | 19 | 3,381 | 0.0056 | 0.4413 | 999 | 900 |
| 10 | Malawi | livestock | HeadCount | 2024-25 | 99,999 | 1 | 13,560 | 0.0001 | 0.3712 | 99,999 | 95,000 |
| 11 | Malawi | assets | Purchase Price | 2010-11 | 9,999,999 | 3 | 2,324 | 0.0013 | 0.3315 | 9,999,999 | 6,000,000 |
| 12 | Burkina_Faso | assets | Quantity | 2014 | 999 | 40 | 50,419 | 0.0008 | 0.3024 | 999 | 500 |
| 13 | Malawi | livestock | HeadCount12MonthsAgo | 2024-25 | 99,999 | 1 | 13,561 | 0.0001 | 0.2995 | 99,999 | 45,000 |
| 14 | Niger | plot_inputs | Quantity | 2011-12 | 999 | 35 | 9,605 | 0.0036 | 0.2819 | 999 | 998 |
| 15 | Burkina_Faso | assets | Purchase Price | 2014 | 9,999,999 | 186 | 50,418 | 0.0037 | 0.2657 | 9,999,999 | 9,999,000 |
| 16 | Niger | cultivation_records | as03bq05 | 2011-12 | 99 | 4 | 603 | 0.0066 | 0.2454 | 99 | 98 |
| 17 | Senegal | plot_inputs | Quantity_received_as_gift | 2021-22 | 9,999 | 4 | 352 | 0.0114 | 0.1657 | 150,000 | 1,200 |
| 18 | Mali | crop_production | Value_sold | 2014-15 | 999,999 | 12 | 10,185 | 0.0012 | 0.1551 | 999,999 | 999,998 |
| 19 | Burkina_Faso | plot_inputs | s16bq03a | 2021-22 | 9,999 | 5 | 12,223 | 0.0004 | 0.1372 | 9,999 | 7,500 |
| 20 | Malawi | assets | Value | 2010-11 | 999,999 | 34 | 43,429 | 0.0008 | 0.0888 | 999,999 | 999,000 |
| 21 | Burkina_Faso | plot_inputs | Quantity | 2021-22 | 9,999 | 5 | 39,789 | 0.0001 | 0.0865 | 13,500 | 7,500 |
| 22 | GhanaLSS | plot_features | Area | 1998-99 | 999 | 1 | 10,569 | 0.0001 | 0.0680 | 999 | 369 |
| 23 | Malawi | crop_production | Value_sold | 2010-11 | 9,999,999 | 1 | 8,280 | 0.0001 | 0.0646 | 9,999,999 | 2,700,000 |
| 24 | Niger | assets | Quantity | 2011-12 | 99 | 21 | 19,506 | 0.0011 | 0.0559 | 99 | 90 |
| 25 | Niger | plot_inputs | Quantity | 2014-15 | 999 | 8 | 8,179 | 0.0010 | 0.0543 | 999 | 700 |
| 26 | Malawi | assets | Value | 2004-05 | 999,999 | 6 | 32,433 | 0.0002 | 0.0509 | 999,999 | 950,000 |
| 27 | GhanaLSS | labor | Occupation | 1988-89 | 99 | 547 | 18,346 | 0.0298 | 0.0483 | 99 | 98 |
| 28 | Niger | farm_cost_operands | as03dq04 | 2011-12 | 99 | 1 | 409 | 0.0024 | 0.0438 | 99 | 84 |
| 29 | GhanaLSS | labor | Occupation | 1987-88 | 99 | 467 | 18,370 | 0.0254 | 0.0415 | 99 | 98 |
| 30 | Burkina_Faso | assets | Age | 2014 | 99 | 85 | 50,413 | 0.0017 | 0.0400 | 99 | 85 |
| 31 | Niger | plot_inputs | Quantity_purchased | 2014-15 | 999 | 2 | 2,873 | 0.0007 | 0.0332 | 999 | 910 |
| 32 | Malawi | livestock | HeadCount12MonthsAgo | 2019-20 | 9,999 | 1 | 12,359 | 0.0001 | 0.0331 | 100,000 | 7,000 |
| 33 | Niger | assets | Age | 2011-12 | 99 | 25 | 19,506 | 0.0013 | 0.0274 | 99 | 98 |
| 34 | Nigeria | plot_inputs | Quantity_purchased | 2010Q3 | 999 | 9 | 4,461 | 0.0020 | 0.0260 | 999 | 950 |
| 35 | EthiopiaRHS | income | LivestockIncome | 1999 | 999 | 1 | 252 | 0.0040 | 0.0246 | 3,475 | 940 |
| 36 | Malawi | assets | Purchase Price | 2010-11 | 999,999 | 2 | 2,324 | 0.0009 | 0.0221 | 9,999,999 | 990,000 |
| 37 | Benin | plot_inputs | Quantity | 2021-22 | 9,999 | 3 | 11,368 | 0.0003 | 0.0147 | 100,000 | 9,998 |
| 38 | Ethiopia | assets | Quantity | 2015-16 | 99 | 11 | 173,390 | 0.0001 | 0.0145 | 99 | 98 |
| 39 | GhanaLSS | nonfood_expenditures | Expenditure | 2016-17 | 99,999 | 4 | 289,917 | 0.0000 | 0.0134 | 725,700 | 85,000 |
| 40 | Mali | crop_production | Value_sold | 2014-15 | 999,998 | 1 | 10,185 | 0.0001 | 0.0129 | 999,999 | 950,000 |
| 41 | Tajikistan | housing | Rooms | 2007 | 99 | 2 | 4,644 | 0.0004 | 0.0128 | 99 | 40 |
| 42 | Niger | crop_production | cycle_area_native | 2011-12 | 999 | 41 | 575 | 0.0713 | 0.0123 | 300,000 | 906 |
| 43 | Uganda | plot_labor | Wage | 2013-14 | 999,999 | 2 | 3,248 | 0.0006 | 0.0114 | 3,000,000 | 980,000 |
| 44 | Senegal | plot_inputs | Quantity | 2018-19 | 9,999 | 1 | 9,906 | 0.0001 | 0.0110 | 17,500 | 8,000 |
| 45 | Benin | crop_production | Quantity_sold | 2021-22 | 9,999 | 2 | 5,064 | 0.0004 | 0.0105 | 85,000 | 9,900 |
| 46 | Uganda | shocks | Onset | 2015-16 | 77 | 1 | 1,023 | 0.0010 | 0.0101 | 77 | 47 |
| 47 | Ethiopia | anthropometry | Weight | 2011-12 | 97 | 3 | 2,482 | 0.0012 | 0.0097 | 97 | 95 |
| 48 | CotedIvoire | crop_production | Quantity | 2021-22 | 9,999 | 8 | 12,527 | 0.0006 | 0.0090 | 800,000 | 9,700 |
| 49 | Ethiopia | people_last7days | wage_hrs | 2015-16 | 98 | 4 | 19,206 | 0.0002 | 0.0088 | 98 | 96 |
| 50 | Ethiopia | people_last7days | wage_hrs | 2011-12 | 98 | 1 | 14,277 | 0.0001 | 0.0083 | 98 | 96 |

#### Ages 97-99 (candidates, not decided)

Served `household_roster` `Age` takes the value 97, 98 or 99 in 30
countries and 100 country-waves (`tierb_age_candidates.json`: per wave,
counts at 94-100 and above, the ratio of 99 to the mean of 94-96, whether
99 is the wave's maximum, and the source variable with its labels).  None
of the source variables is decoded by (b): those with nonresponse labels
(Mali 2014-15 `s01q04a`, Niger `ms01q06a`/`MS01Q06A`: 98 NSP, 99
Manquant; Uganda `h2q9b` 98/99 don't know, a birth month feeding the age)
also carry answer labels, so they are `keep`.

| country | waves | 94-96 | 97 | 98 | 99 | max | waves with max 99 |
|---|---:|---:|---:|---:|---:|---:|---:|
| GhanaLSS | 7 | 144 | 23 | 44 | 149 | 99 | 7 |
| Uganda | 8 | 49 | 9 | 14 | 134 | 110 | 0 |
| GhanaAHIES | 12 | 287 | 118 | 87 | 54 | 122 | 0 |
| Nigeria | 10 | 108 | 25 | 55 | 39 | 120 | 0 |
| Burkina_Faso | 3 | 80 | 10 | 8 | 36 | 115 | 1 |
| Malawi | 6 | 121 | 16 | 28 | 17 | 119 | 0 |
| Togo | 2 | 18 | 4 | 3 | 14 | 110 | 0 |
| Pakistan | 1 | 10 | 1 | 0 | 13 | 120 | 0 |
| Iraq | 2 | 109 | 22 | 8 | 12 | 120 | 0 |
| Senegal | 2 | 43 | 6 | 6 | 9 | 108 | 0 |
| Mali | 2 | 22 | 11 | 8 | 8 | 120 | 0 |
| Tanzania | 5 | 30 | 10 | 9 | 8 | 108 | 0 |
| Ethiopia | 5 | 25 | 33 | 11 | 8 | 100 | 3 |
| GhanaSPS | 3 | 55 | 6 | 12 | 7 | 120 | 0 |
| CotedIvoire | 3 | 23 | 8 | 4 | 5 | 119 | 0 |
| Niger | 1 | 2 | 1 | 2 | 4 | 110 | 0 |
| EthiopiaRHS | 6 | 20 | 7 | 5 | 3 | 105 | 1 |
| Timor-Leste | 1 | 0 | 0 | 0 | 3 | 99 | 1 |
| Guinea-Bissau | 2 | 20 | 7 | 4 | 3 | 100 | 0 |
| Albania | 6 | 42 | 10 | 6 | 3 | 108 | 0 |
| South Africa | 1 | 4 | 0 | 0 | 2 | 110 | 0 |
| Guatemala | 1 | 7 | 0 | 3 | 2 | 99 | 1 |
| Tajikistan | 3 | 6 | 4 | 2 | 1 | 109 | 1 |
| Guyana | 1 | 0 | 0 | 0 | 1 | 99 | 1 |
| Benin | 2 | 26 | 8 | 3 | 1 | 106 | 0 |
| Kazakhstan | 1 | 2 | 0 | 1 | 1 | 99 | 1 |
| Azerbaijan | 1 | 13 | 1 | 1 | 0 | 110 | 0 |
| Kosovo | 1 | 3 | 0 | 1 | 0 | 105 | 0 |
| Peru | 1 | 2 | 1 | 2 | 0 | 98 | 0 |
| Serbia | 1 | 10 | 3 | 1 | 0 | 100 | 0 |

What the evidence is consistent with, for whoever decides (nothing is
decided):
* **A top code, in GhanaLSS**: 99 is the maximum in all seven
  waves, nothing is served above it, and 99 holds more than its
  neighbours (4-49 cells; 1.3-5.6 times the mean at 94-96), the mass a
  "99 or older" code collects.  99 is also the maximum in single waves
  elsewhere, with 1-19 cells: Burkina 2014, Ethiopia 2013-14, 2015-16,
  2018-19, EthiopiaRHS 1989, Guatemala 2000, Guyana 1992, Kazakhstan
  1996, Tajikistan 2007, Timor-Leste 2001.
* **A sentinel, in Uganda 2011-12**: 116 ages of 99 against 0-3 at each
  of 94-98, 3 at 100 and 1 above (maximum 101).  Counted natively
  (`GSEC2.dta` `h2q8`, read with the decode off): the same 116, and 67 of
  them carry birth year `h2q9c` = 9999 (112 cells of 9999 in that
  variable, a code the age reduction already treats as unknown), 41 carry
  no year and 8 a real one: 1912 fits an age of 99, 1905 does not, and
  six (1979, 1988, 1994, 1995, 2007, 2008) cannot.  `h2q8` has no value labels, so (b) has nothing to
  decode.  `Uganda/_/CONTENTS.org` ("UNPS 99 in education and birth
  months") already says 99 in `h2q8` "needs its own evidence"; this is
  that evidence, not a ruling.  `age_ev.txt`'s native rows begin at
  2015-16, so this is the only native count for 2011-12.  Weak elsewhere:
  Niger 2021-22 has 4 at 99 against a mean of 0.7 at 94-96, with ages
  served up to 110.
* In the other countries 97-99 sit in a tail that continues past 100,
  which reads as reported ages.

### 10.9 Residence answers decoded from a code (maintainer ruling, 2026-12-18)

*Ruling* (relayed by the coordinator): a residence datum decoded from a
missing-value code counts the person as PRESENT in
`household_characteristics`.  A refusal is not a move-out.  `MonthsSpent`
stays NA (numbers only).  The rule is general (`MonthsSpent`,
`MonthsAway`, `WeeksAway`, any country); a skipped question is still
excluded.

*Why a mark.*  After the decode a refused answer and a question not put
are both NA, and `roster_to_characteristics` reads NA as "not asked"
(`keep = ~isnan(ms) & ((ms > 0) | (age < 1))`).  The report is per
(file, variable, code), not per person, and `household_characteristics`
is derived at read time from the cached roster, so the distinction has to
be a column of the roster.  It is produced where the decode's mask still
exists, before any myvar transform: `get_dataframe` -> `apply_on_read`
appends the read's mask to a `missing_codes.collect_masks()` block, and
`df_data_grabber` turns it into `ResidenceMissingCode` for its residence
targets (`missing_codes.residence_mark`).  Not carried on `df.attrs`: a
positional mask goes stale after a filter, and pandas `json.dumps` the
attrs on `to_parquet`.  The column is written only for a frame that holds
a decoded residence cell (True there, False for the read's other people),
so no other frame changes; NA or an absent column reads as "not coded".
Declared `optional: true` (type bool) under `household_roster` in
`lsms_library/data_info.yml`, beside `Departed`.  The consumer applies it
once, after the three-way coalesce, as `keep |= coded & isnan(ms)`, and a
wave whose only residence data are codes is not a "dead wave".  No other
code reimplements the residence filter (`rg -i 'monthsspent|monthsaway|weeksaway'`
over `lsms_library/*.py`).

*Not covered*: the consumer does not consult `Departed`, so a marked
leaver would be counted; no country serves both today.

*Not automatic*: a script that reads its residence variable with
`get_dataframe` and builds the column itself.  None of the 12 scripts that
name a residence column reads a decoded code (Tanzania `hb_10`, Cambodia
`s02q14` via YAML, Iraq a constant, the rest YAML-sourced or no residence
question).  `collect_masks` / `residence_mark` are public for such a script.

*Census* (the static scan and the two 38-country arms agree): 73 YAML
residence myvars in 26 countries; a decode entry on the source variable
only in Serbia and Montenegro (2002 `mesecpri`, 99 cells; 2003 `mes`,
code 98, 0 cells).  In the head arm only Serbia and Montenegro's roster
carries the column, and between base `af21638a8` and head `7c688dee3` the
only served difference in 547 tables is that roster (the 99 cells and the
column).

*Outside the decode* (reported, not folded in; each needs its own ruling):

| country, wave | source | code | people | households | all members coded | at base |
|---|---|---|---:|---:|---:|---|
| Mali 2014-15 | `EACIIND_p1.dta` `s01q11` | 99 'Manquant' (tier A `keep`: the variable also labels '36 mois et plus') | 350 | 112 | 20 (148 people) | `mali.MonthsSpent` maps it to NA; excluded; all 20 are among the 23 households absent from `household_characteristics` (3,804 in the roster, 3,781 in the table) |
| Peru 1994 | `REG02.DTA` `b08` | 99 (`_null_sentinels`) | 3 | 3 | 0 | NA; excluded |
| Burkina Faso 2014 | `B3A` | 9 'Valeur manquante' (`keep`) | 0 | | | |
| Mali 2018-19 | `s01q12` | -999999999 (`keep`) | 0 | | | |

*Tests* (`tests/test_gh1983_residence.py`): a mixed household (an answer,
a refusal and a leaver: 2 counted), an all-refusal household, an answered
0; `MonthsAway` and `WeeksAway`; a real answer in another column decides;
a wave of codes only; the producer on a float32 `.dta` (the decoded code
marked, a stored NA and a decoded `Age` not); through a transform; no
column without a coded cell or for a non-residence target; a native read;
and, against S3, Serbia and Montenegro (8,934 households, 27,733 people,
99 marked).  Mutants: the producer drops the mark, 3 fail (the Serbia and
Montenegro test on `8923 == 8934`); the consumer ignores it, 5 fail.

*Cache*: `df_data_grabber` and the mask hook are fingerprinted, inside
this PR's one re-warm (`745e70598` -> `7c688dee3`: 456 / 1,909 / 40).
A no-op in `roster_to_characteristics` alone moves 0 of 456 tables, 0 of
1,927 waves, 0 of 40 `build_transforms_fingerprint` and 0 of 169
`framework_imports_fingerprint` (no country or wave script imports it).
`data_info.yml` and the `.org` / guide edits are not build inputs.

## §11 PR body draft (2026-12-18, revised after the first and second reviews)

**issue 1983: decode missing-value codes at the source read**

Branch `feature/1983-missing-codes`.  Code head `ba58bdbd8` (the second
review's findings); after it only guide, test and ledger commits and a
merge, none of which is a build input.  Merged with
GitHub `development` at `25622443850` (PR #2148), `af21638a8` (PR #2154;
merge commit `7ded8af11`), `5f4dfd09b` (PR #2164; merge commit
`f4d9904fc`), `c0eaf47da` (PR #2169; merge commit `b49228e29`) and
`cefc5faa7` (PRs #2171 and #2170; merge commit `5a7c7a9fc`, the head
measured for the cache cost and the closest tests below).  `ae2db5ed9`'s message describes a `CLAUDE.md` section
that landed in `cbbccb347`: `CLAUDE.md` is a link to `AGENTS.md`, and the
first commit staged the link.

### What changes

* **`local_tools.get_dataframe` decodes missing-value codes** after the
  read, per source file and variable, before any wave hook, visit sum,
  unit conversion or price (ruling 4 of 2026-12-17).  Two per-country files
  decide, both folded into `Wave._input_hash` by name and only where they
  exist:
  * `_/missing_codes_tier_a.yml` (31 countries), generated by
    `scripts/generate_missing_codes.py` and never edited by hand: a code
    whose own value label is nonresponse (tier A).  A variable is decoded
    only when every label it carries is nonresponse (option (b)); the rest
    are listed as `keep` and served as before.
  * `_/missing_codes.yml` (Burkina Faso, Mali, Niger): 29 tier-B
    decisions, each with a meaning and evidence.  They replace the
    country-local masks of #2020 and #1594 (Mali 2014-15), #2054 and #2058
    (Burkina 2021-22) and #1997 (Niger 2011-12, 2014-15), which are
    removed.  Mali's bill-only relabel to `u='Value'` is the
    `pair: separate-amount` policy.  `pair:` is documentation: no code
    reads it, the wave hook calls `missing_codes.separate_amount`, and a
    config test requires the two to agree in both directions.
  * Tier C (suspect) is counted and warned (`SuspectCodeWarning`), never
    decoded.  `LSMS_CODES_STRICT=1` makes it a `MissingCodeError`.
* **A code matches in the column's own precision.**  A float32 column
  cannot hold 99889988 and stores 99889984; that value is decoded as the
  code (ruling 1 covers single-precision representations).  The same holds
  for float16, nullable `Float32`, float32 categories and float32 scalars
  in an object column.  A float64 or integer column holding 99889984 is
  left alone, as is a value two listed codes share (99999998 and 99999999
  are both 1e8 in float32) or one that is itself a listed code (Mali lists
  `9999.900390625` beside `9999.9`).  Stata has no half-precision
  storage type and the SPSS and CSV readers return float64; a parquet
  source could hold float16, which is handled, but no source was scanned
  for one.
* **Refusals** (`MissingCodeConfigError`): a curated decision whose
  variable is not in its file; a decision on a variable read as value
  labels, holding label text that is not tier A, whose code appears
  nowhere as a number, unless the decision states the code's label
  (`value_labels: {97: NR}`, which then decodes the text too, so the
  label-converting and code-preserving reads agree; or `null`, no label);
  a code that is not a finite number (`true`, a string, NaN, a Stata tag);
  a top level that is not a mapping, or a `decisions:` that is not a list.
  A stated label text that matches no cell on a label read, beside label
  text that nothing explains, warns `ValueLabelWarning` naming that text.
  It also fires when the text is right and the file holds no cell of the
  code, which a label read cannot tell apart; a `null` cannot be checked
  there at all.  None of the 29 shipped decisions
  declares `value_labels`.
* **Native reads**: `get_dataframe(..., missing_codes=False)` or a read
  inside `missing_codes.native()` returns the stored values.
  `derivation_inputs`, `source_access` and `food_audit` read this way.
* **The report**: one record per decoded file, variable and code
  (`missing_code_reports()`), stamped into L2 parquets
  (`lsms_missing_code_audit`) and replayed on warm reads, filtered to the
  waves served.  `df.attrs['missing_codes']` summarises the reports of the
  Country call that served the frame (`scope: 'source files read'`: cells
  in the files read, not cells served), counting each
  `(file, variable, code)` once.  Derived tables carry their source's
  summary, and `Feature()` carries it (`_ATTRS_CARRIERS`).
* **A decoded residence answer counts as present** (ruling of
  2026-12-18).  The read marks a person whose `MonthsSpent`, `MonthsAway`
  or `WeeksAway` source held a decoded code: `ResidenceMissingCode`
  (boolean, declared `optional: true` in `lsms_library/data_info.yml`),
  written by `df_data_grabber` only for a frame that holds such a cell.
  `roster_to_characteristics` counts a marked NA as present and still
  drops an unmarked one (a question not put).  A code that means only
  "not applicable" (`skip`) is not marked: it is a question not put too.
  A script that reads its
  residence variable with `get_dataframe` gets no mark; none reads a
  decoded residence code today (`missing_codes.collect_masks` /
  `residence_mark` are there for one that does).
* **Mali 2014-15 hook**: a purchase line with no quantity, a zero amount
  and a recorded unit is selected (ruling of 2026-12-18), so the 21 #2020
  purchases stay served.
* **Documentation**: a section in `CLAUDE.md` beside the sibling audits,
  a dated sentence in its "MonthsSpent / MonthsAway / WeeksAway" section,
  and `docs/guide/missing-codes.md`.

### What is served differently

Cold, private roots, GitHub `development` `af21638a8` against head
`7c688dee3`, and for Senegal `5f4dfd09b` against `f4d9904fc`.  Why the
first pair stands for the final one: PR #2164 moves the cache hashes of
Senegal's tables only, identically on both sides (`af21638a8` ->
`5f4dfd09b` and `7c688dee3` -> `f4d9904fc`: 19 of 456 tables and 38 of
1,927 wave tables, all Senegal; 0 `build_transforms_fingerprint`, 0
`framework_imports_fingerprint`), and its only library edit outside
Senegal is prose in `ehcvm.py`.  So every other table is built from the
same inputs by the same code as measured, and Senegal is re-measured:
22 of 22 tables frame-equal with equal attrs, and 49 of 49 cached
parquets frame-equal with equal metadata.  (No EHCVM country's table or
framework fingerprint moves, which is the measured side of "prose".)

Which head each number comes from:
* re-taken at `5f4dfd09b` / `f4d9904fc`: the hash probe and its controls,
  Senegal's tables and parquets, and the suites;
* taken at `af21638a8` / `7c688dee3` and carried: the 38-country tables,
  the cached parquets, the Wave, `Feature` and `derivation_inputs` calls,
  and the item-5 counts (re-read from that head's attrs: unchanged);
* taken at `25622443850` / `23afd2fc9` and not re-taken: the split of
  Mali's 157 rows (95 / 31 / 31), Serbia and Montenegro's 67 households
  and 48 clusters, the census reconciliation (§10.4), the float32 scan,
  the 29 decisions in both read modes, and the first 18 mutants.

Country tables over all 38 countries with a config; the
Wave, `Feature` and `derivation_inputs` calls over 17 (the review's 16
plus Serbia and Montenegro: Albania, Burkina Faso, Cambodia, GhanaAHIES,
GhanaLSS, GhanaSPS, Iraq, Liberia, Malawi, Mali, Niger, Nigeria, Serbia,
Serbia and Montenegro, Tajikistan, Tanzania, Uganda).

| check | result |
|---|---|
| Country tables, 38 countries | 546 of 547 frame-equal (index, columns, dtypes, values; a table that fails, fails the same way on both sides: Nepal and Armenia have no microdata, Peru's six tables with no wave source).  The other is Serbia and Montenegro `household_roster` (below).  Attrs other than `missing_codes` equal in 528 of 528 frames served |
| Cached parquets: every parquet in the two data roots (Wave and Country tiers, including those the calls below wrote) | 1,593 in both, none on one side only; 1,586 frame-equal.  The 7 others: Mali `2014-15/_/food_acquired`, `var/food_acquired` (427,368 -> 427,228; the 140 rows hold no quantity or amount, the rows in common are equal), `2018-19/_/cluster_features`, `2021-22/_/cluster_features`, `var/cluster_features`, and Serbia and Montenegro `2002/_/household_roster`, `var/household_roster`.  Schema metadata, apart from the cache hash, the missing-code stamp and pyarrow's `pandas` key, equal in 1,589: Serbia and Montenegro's two roster parquets record the new column in their column lists, and two Malawi parquets store attrs under another key (below).  Read-back attrs other than `missing_codes` equal in 1,593 of 1,593 |
| Wave API: Mali 2014-15 `food_acquired`, 2018-19 and 2021-22 `cluster_features`, `household_roster` in each Mali wave; Serbia and Montenegro 2002 `household_roster`, `cluster_features` | 4 of 8 equal; the other 4 below |
| `Feature()` over the 17 countries: `household_roster`, `sample`, `cluster_features`, `household_characteristics`, `food_acquired`, `food_expenditures`, `food_quantities`, `interview_date`, `plot_features` | 8 of 9 equal, `household_characteristics` included (512,818 rows both sides).  `household_roster` differs only in Serbia and Montenegro's rows: `MonthsSpent` in 99 cells and the new `ResidenceMissingCode` column (True on those 99, False on the other 19,626 rows of 2002, NA elsewhere) |
| `derivation_inputs`, every country-specific registry key and wave (8 of the 17 countries have one) | 226 of 226 calls frame-equal; 4 Uganda calls (`unlocated-identity`) fail the same way on both sides |
| Warnings raised by the Wave, `Feature` and `derivation_inputs` calls; their attrs | the same classes on both sides; attrs equal |

**Serbia and Montenegro 2002 (Country API).**  The 2002 files are Stata
`float` where they hold the refusal code 99889988, so they store
99889984, which the exact compare of the first head missed.
* `household_roster`: same 27,752 rows.  `MonthsSpent` was 99,889,984 for
  99 people (all 2002; 67 households, 48 clusters; wave mean 501,361) and
  is now NA; the 2002 mean is 11.62, as in 2003.  Those 99 people carry
  `ResidenceMissingCode` True; the column is False for the rest of 2002
  and NA for 2003.  Every other column is equal.
* `household_characteristics`: frame-equal to base (8,934 households,
  27,733 people counted).  A refused residence answer counts the person
  as present (ruling of 2026-12-18).  Without the mark (head `23afd2fc9`),
  the roster filter read the refusals as "not asked": 11 households whose
  every member refused (30 people) left the table and 56 more lost 69
  counted members (8,934 -> 8,923).
* Under `LSMS_BUILD_BACKEND=make`, on a private root at `456d364b5`
  (code-identical to `f4d9904fc`): `household_roster` is not
  `materialize: make` here, so that backend builds it with the same
  `load_from_waves` and writes no country parquet.  A cold read, a warm
  fresh-process read (served from the wave parquets), and a
  default-backend read of that root each serve 99 marked people (99 in
  the 2002 Wave call too), 8,934 households and 27,733 people.
* `waves=` subsets on that root: `['2002']` serves 19,725 roster rows, 99
  marked, and 6,386 households; `['2003']` serves 8,027 rows without the
  column (that wave produces none) and 2,548 households; together 8,934,
  the all-wave count.
* `cluster_features`, `sample`, `life_satisfaction`: unchanged.  No new
  NaN index key (the decoded variables are a column and two unserved
  birth-date fields).

**Wave API (Mali).**
* `Country('Mali')['2014-15'].food_acquired()`: 156,676 -> 156,519
  rows.  The 157 rows are the only difference (no row is new); none has a
  quantity or an amount (95 produced, 31 in kind, 31 purchased).  The
  Country finalizer already dropped them, so `Country('Mali').food_acquired()`
  is frame-equal; the L2-country parquet held 140 of them at base.
* `Country('Mali')['2018-19'].cluster_features()` and `['2021-22']`: the
  labelled coordinate code was served as the text `'missing'` on 1,365
  and 24 rows and is now NA (`Latitude` NA 3,091 -> 4,456 and 0 -> 24).
  The Country table was already NA there and is frame-equal.
* `Country('Serbia and Montenegro')['2002'].household_roster()`:
  `MonthsSpent` 99 cells and the mark, as above.

**Where a wave script's attrs are stored.**  Two Malawi 2024-25 wave
parquets (`crop_production`, `plot_inputs`) store `df.attrs`
(`perennial_crop_production`, `seed_purchase_mixed_units`) under pyarrow's
`pandas` metadata (`attributes`) at head, and under pandas' own
`PANDAS_ATTRS` key at base.  A script write that carries a missing-code
stamp goes through `to_parquet`'s stamped branch (`pa.Table.from_pandas`),
which base already used for every write with a cache hash.
`pd.read_parquet` restores the attrs from either key (read back equal),
and nothing in `lsms_library`, `tests`, `bench` or `scripts` reads
`PANDAS_ATTRS`.

**Unchanged**: every other Country table (546 of 547 frame-equal); the
21 Mali purchases
(served, `u='Value'`, `Expenditure` 0); Mali 2014-15 expenditure.
Tables gain `attrs['missing_codes']`.

### Cache cost

* **One full-corpus cold re-warm.**  Against `cefc5faa7` (head
  `5a7c7a9fc`), as against `5f4dfd09b` (head `f4d9904fc`) and `af21638a8`
  (head `7c688dee3`): 456 of 456
  `Country._table_cache_hash`, 1,909 of 1,927 `Wave._input_hash` (18 are
  `None` on both sides), 40 of 40 `build_transforms_fingerprint`, and 116
  of 169 per-directory `framework_imports_fingerprint` values (country
  and wave `_/`; 53 hold no `.py` or import nothing that moved).  Each
  later fingerprinted edit of this branch moved the same 456 / 1,909 / 40
  again (`982322024` -> `23afd2fc9`; `745e70598` -> `7c688dee3`, the
  residence mark), so the PR still costs one re-warm.
* Positive controls: a no-op statement in `_stored_as` or `_decision_code`
  (at `23afd2fc9`; `_stored_as` again at `745e70598`) or in
  `residence_mark` (at `7c688dee3`, `f4d9904fc` and `5a7c7a9fc`) moves
  456 / 1,909 / 40; the `residence_mark` control also moves 64 of 169
  `framework_imports_fingerprint`.  Negative controls: the same statement
  in `summary` moves 0 / 0 / 0 at each of those heads (and 0
  `framework_imports_fingerprint` at `7c688dee3`, `f4d9904fc` and
  `5a7c7a9fc`).  The second review's changes to `decode` and
  `residence_mark` (`9d53667a4`, `ba58bdbd8`) are inside the same
  re-warm.  The reviewer counts 117 moved `framework_imports_fingerprint`
  values over 125 directories holding a `.py`, against 116 of 169 here;
  the difference of one is not traced and changes nothing in the
  re-warm.
* The edits that are free: the distinct count (`53cb61d90` ->
  `982322024`), the native read in `derivation_inputs` after the merge
  (`7ded8af11` -> `745e70598`), a no-op in `roster_to_characteristics`
  (no country or wave script imports it: 0 / 0 / 0 / 0), and the
  `ResidenceMissingCode` declaration in `lsms_library/data_info.yml`
  (0 / 0 / 0 / 0; the canonical schema is not a build input).
* Afterwards, an edit to a country's two files re-warms that country only.
* An edit to the report or replay code moves nothing.  The prepared-Make
  replay is in its own helper, `country._replay_prepared_missing_codes`,
  listed in `_EXCLUDED_CALLABLES` (the #908/#1040 read-gate pattern).
* Not free: `decode`, `load_tier_a`, `load_decisions` and their helpers,
  which `get_dataframe` reaches, and `df_data_grabber`'s mark
  (`collect_masks`, `residence_mark`).

### Rulings

* 2026-12-17, maintainer (issue comment 7810810109): candidate codes
  `9+[789]`; one decision per file, variable and code; tiers A, B and C;
  decode at the source read; scan at acquisition; served fields first.
* 2026-12-17, maintainer (comment 7826866034): tier A covers any code whose
  own label is nonresponse; decode numbers only; `Manquant` becomes missing
  where a mapping serves it, `Non-concerné` stays `False` as a tier-B
  decision; a decoded index key becomes `Unknown`; `LSMS_CODES_STRICT`.
  **Not implemented: a decoded index key becomes NaN, not `Unknown`.**
  Mali 2018-19 has 24 YAML index uses of variables whose only labels are
  nonresponse (`grappe`, `s01q00a`, `numind`, code -999999999); no served
  table changes today.
* 2026-12-17, coordinator: option (b), a variable is decoded only when
  every label is tier A.
* 2026-12-18, maintainer (comment 7846290664): the 21 Mali rows stay
  served; the 24 branch-built parquets in the shared cache are deleted.
* 2026-12-18, coordinator: the summary describes the serving call; the
  prepared-Make replay leaves the fingerprinted closure.
* 2026-12-18, maintainer (relayed): a residence answer decoded from a
  missing-value code counts the person as present in
  `household_characteristics`; a refusal is not a move-out.  `MonthsSpent`
  stays NA.  General: `MonthsSpent`, `MonthsAway`, `WeeksAway`, any
  country (§10.9).
* 2026-12-18, maintainer (relayed): household identifiers in the ledger
  and tests are not personal data.  The ledger and the Mali test had
  already been changed to item counts and a digest of the keys; that
  stays.

### Merge with `development`

**`cefc5faa7` (PRs #2171 and #2170, merge commit `5a7c7a9fc`).**  One file
changed on both sides since `c0eaf47da`:
`lsms_library/countries/Uganda/_/CONTENTS.org`, on separate hunks; no
conflict.  Every other file development changed is development's blob in
the merge, development's Uganda hunk is carried intact (same patch-id),
and the branch's diff against `cefc5faa7` has the same patch-id as its
diff against `c0eaf47da`.

**`c0eaf47da` (PR #2169, merge commit `b49228e29`).**  One file changed
on both sides since `5f4dfd09b`: `AGENTS.md` (#2169 adds the `plot_labor`
Site Q row); no conflict.  Every other file development changed is
development's blob in the merge, the merge adds exactly development's
`AGENTS.md` lines, and the branch's own diff is unchanged.

**`5f4dfd09b` (PR #2164, merge commit `f4d9904fc`).**  One file changed
on both sides since `af21638a8`: `lsms_library/countries/Burkina_Faso/_/CONTENTS.org`.
No textual conflict; both sides' text kept.  No missing-code decision
touches a file #2164 reads differently: Senegal has no curated
`_/missing_codes.yml`, and its tier-A table names no `s07b` file (#2164
reads `s07bq03b` and `s07bq07b` of `s07b_me_sen2018.dta`) and no
`ehcvm_nsu` file.

**`af21638a8` (PR #2154, merge commit `7ded8af11`).**  Files changed on
both sides since `25622443850`: `AGENTS.md`, `lsms_library/country.py`,
`lsms_library/derivations.py` and `lsms_library/feature.py`.  No textual
conflict.  One semantic resolution: development's new route in
`derivations.call_inputs` (an all-waves entry whose inputs callable has a
default `wave`, called bare) was not inside `missing_codes.native()`;
`745e70598` wraps it, and a test pins all four routes.  The purchase-gap
entry still settles (`_attach_table_derivations` in `_finalize_result`,
before the missing-codes summary; `_settle_purchase_gap_derivation` in
the derived food path; `tests/test_purchase_gap_valuation.py` passes),
and `_ATTRS_CARRIERS` still ends with the `missing_codes` carrier.  The
merged areas' tests: 582 passed, 2 skipped, 1 xfailed.  The 158
registered inputs callables do not call a Country table directly (Nigeria's
`inputs_shocks_w1_rank_withheld` builds a Wave for its resources and reads
through `df_data_grabber`), so `native()` covers every read they make.

**`25622443850` (PR #2148).**  Conflicts, all appended sections at the end
of a `CONTENTS.org` (both kept): Burkina Faso, Mali, Niger.  Auto-merged: Burkina 2021-22
`data_info.yml` and `mapping.py`.  `food_audit.py` did not overlap as
text but did in effect: its screens read the raw 7B files, and the decode
hid Burkina's two #2054 panel bills of 9,999 from them (three upstream
counts failed).  It now reads as stored.  Senegal's `CONTENTS.org` did not
overlap.

### Tests

The suite the Makefile way (`--dist=loadfile`, `LSMS_BUILD_WORKERS=1`,
BLAS pinned, `-rs`), on the 38-country head root, one run at a time.
That root (`sue1983-head38-7c688de`) was built at `7c688dee3`, and its
Senegal was rebuilt at `f4d9904fc` before the `f4d9904fc` runs (only
Senegal's hashes differ).  The S3-gated tests ran (none of the
`gh1983` tests is in the skip list):

| head | `-n` | result |
|---|---|---|
| `f4d9904fc` | 12 | 25,937 passed, 276 skipped, 9 xfailed, 1 xpassed; exit 0 (36 min) |
| `f4d9904fc` | 8 | 25,937 passed, 276 skipped, 9 xfailed, 1 xpassed; exit 0 (44 min) |
| `7c688dee3` | 8 | 25,926 passed, 276 skipped, 9 xfailed, 1 xpassed; exit 0 (42 min) |

The 11 more tests at `f4d9904fc` are #2164's (collected: 22,852 against
22,841; the only test files that differ between the two heads are
#2164's four).

**At `5a7c7a9fc` the full suite was not re-run.**  Every hash moved
again (the second review's edits to `decode` and `residence_mark`), so the
head root is stale, and a cold re-warm of 38 countries before the suite
is well over the 45-minute budget.  Run instead, on a private root at
`5a7c7a9fc` (`-n 4 --dist=loadfile`, BLAS pinned, `LSMS_BUILD_WORKERS=1`):
the ten files closest to this code (`test_gh1983_*` (five),
`test_missing_codes.py`, `test_feature_attrs_carriers.py`,
`test_household_characteristics_single_member.py`,
`test_roster_to_characteristics_movers.py`,
`test_gh323_mali_cartesian.py`): **222 passed, 0 skipped, 0 failed**
(3 min 34 s), the live Mali and Serbia and Montenegro tests included.
Serbia and Montenegro cold and then warm in a fresh process: 99 marked,
8,934 households, 27,733 people, and 99 marked through the Wave API, as
before.  The 15 test files development changed between `5f4dfd09b` and
`cefc5faa7` (Uganda's 11, `test_capeau_dercon.py`,
`test_food_iu_ladder.py`, `test_metrology_reader.py`,
`test_population.py`), run on the merged code: **461 passed, 0 skipped,
0 failed**.  Nothing those PRs read is decoded: Uganda has no missing-code
entry of any kind, Niger's change is `population.yml`, and the new
`metrology` and `_food_iu` modules read no source file.  (A first `-n 8` run at
`ae2db5ed9` used an empty root by mistake, as in §10.7; not counted.)

New: `tests/test_gh1983_review_fixes.py` (float32 carriers and their
exceptions, end to end through a Stata file; the absent-variable refusal
through a real `Country` on a synthetic country; the label-text refusal
and `value_labels`; `load_decisions` refusals; every shipped decision's
file is present or has its sidecar, and, against S3, every decision
variable is in its file).  Two existing fixtures that skipped on any
exception now re-raise `MissingCodeConfigError` and `MissingCodeError`
first (`test_gh323_mali_cartesian.py`, `test_feature_attrs_carriers.py`).
`tests/test_gh1983_residence.py` pins the residence ruling (§10.9): a
mixed household (an answer, a refusal and a leaver), every residence
column, the coalesce, the producer on a float32 Stata file, and against
S3 Serbia and Montenegro's 8,934 households.  `test_gh1983_review_fixes.py`
also pins that all four `derivation_inputs` routes read natively.

Mutations (each applied alone to a copy of `23afd2fc9`;
`test_missing_codes.py` + `test_gh1983_review_fixes.py`; unmutated: all
pass):

| rule mutated | caught by |
|---|---|
| float32 alternate, numeric columns, removed | `test_a_float32_column_decodes_the_codes_float32_value` |
| float32 alternate, object columns, removed | `test_other_float32_carriers` (object carrier) |
| alternate decoded although two codes share it | `test_two_codes_sharing_a_float32_value_decode_neither` |
| alternate decoded although it is itself a listed code | `test_a_listed_float32_value_keeps_its_own_report` |
| alternates applied to every numeric width | `test_a_float32_column_decodes_the_codes_float32_value` |
| absent decision variable skipped instead of refused | `test_a_decision_whose_variable_is_absent_is_refused` |
| label-text refusal removed | `test_a_labelled_code_without_its_label_is_refused_on_a_label_read` |
| label-text refusal fired on tier-A-only text | `test_an_unlabelled_code_on_a_labelled_variable_is_matched_as_a_number` |
| declared label not decoded | `test_a_declared_label_makes_the_two_reads_agree[False]` |
| `when:` ignored on the declared label | `test_a_declared_label_makes_the_two_reads_agree[True]` |
| `when:` ignored on the number | `test_decode_tiers` |
| summary sums every report | `test_a_cell_counts_once_in_the_summary` |
| ambiguous label keyed by meaning only | `test_a_cell_counts_once_in_the_summary` |
| `keep` variables decoded (numbers only off) | `test_decode_tiers` |
| labelled code accepted in the curated file | `test_a_labelled_code_in_the_curated_file_is_refused` |
| a decision's `served` value loses to the generated decode | `test_served_value` |
| `codes: [true]` accepted | `test_load_decisions_refuses` (`codes: [true]`) |
| top level not checked for a mapping | **survived** (the existing case, a list of strings, failed later); added a list of mappings to `test_load_decisions_refuses`, now caught |

At `7c688dee3`, on `test_gh1983_residence.py` and
`test_gh1983_review_fixes.py`: the producer drops the residence mark, 3
fail (the Serbia and Montenegro test on `8923 == 8934`); the consumer
ignores it, 5 fail; `derivations.call_inputs`' bare route left unwrapped,
1 fails.

The second review's seven surviving mutants, re-run at `5a7c7a9fc`, each
alone on a scratch copy, over eight files (`test_gh1983_residence.py`,
`test_gh1983_review_fixes.py`, `test_gh1983_warm_replay.py`,
`test_missing_codes.py`, `test_gh1983_mali_food_quantities.py`,
`test_feature_attrs_carriers.py`,
`test_roster_to_characteristics_movers.py`,
`test_household_characteristics_single_member.py`; S3-gated tests left
out).  The copy holds no `bench/`, so `test_census_uses_the_library_rule`
fails in every arm, the unmutated one included (it passes in the
checkout); it is left out of the counts.

| mutant | result |
|---|---|
| L2-country replay call removed | caught: `test_the_report_survives_a_warm_read_in_a_fresh_process` (both write routes) |
| wave-tier replay call removed | caught: the same two |
| derived food table summarised under its own name | caught: the same two |
| first decode mask instead of the last | survives (no decoded read is nested in another today) |
| the smaller of two reports kept | survives (no test has two reports on one cell with different counts) |
| Malawi Module D decode dropped (`malawi.py:1538`) | survives (changes no served Malawi value) |
| `_pick_up_stamp` returns early | survives (reports only) |

The new test also fails, checked one at a time in the checkout, when
`_replay_missing_code_stamp` returns early and when its call at the
`assume_cache_fresh` read is removed.  The residence `skip` test fails
(3 counted, not 2) when `residence_mark` ignores the skip-only cells; the
hook test fails when Mali's hook stops calling `separate_amount` and when
its two decisions say `policy: keep`.

### What remains

* **Missing residence answers outside the decode** (§10.9): Mali 2014-15
  `s01q11` 'Manquant' (350 people in 112 households; 20 households, 148
  people, have no other answer, and are 20 of the 23 households absent
  from `household_characteristics`) and Peru 1994 `b08` 99 (3 people).  A
  country function maps them to NA, so they are not marked and are still
  excluded, as at base.  They fall under the 2026-12-18 ruling's words;
  folding them in needs its own decision.
* **A decoded index key becomes NaN, not `Unknown`** (ruling of
  2026-12-17, not implemented; see Rulings).
* **A marked leaver would be counted.**  `roster_to_characteristics`
  keeps a marked NA without looking at `Departed`, so a person the roster
  flags as having left whose residence answer was a decoded code would
  count as present.  No such person exists today (only Serbia and
  Montenegro carries the mark, and it serves no `Departed`).
* **Tier-B queue**: 230 candidates in served frames, headed by Niger
  `assets` `Value` 2014-15 (9,999,999,999 is 96% of the column's mass)
  (§10.8, `1983-missing-codes-census/tierb_queue.json`).
* **Ages 97-99**: served in 30 countries and 100 country-waves.  GhanaLSS
  99 reads as a top code, Uganda 2011-12 as a sentinel; nothing decided
  (§10.8, `tierb_age_candidates.json`).
* **Tanzania's tier-A table predates #2127** (#2158).  Regenerated
  off-tree: 379 files with a dictionary against 275, adding 22 files and
  178 variables (123 `decode`, 55 `keep`).  Not regenerated here, because
  it can change served Tanzania tables; a decision.  Neither table has an
  entry on a residence source (`upd4_hh_b.dta` `hb_10`, read by the
  `2008-15` script; `hh_b10` in 2019-20 and 2020-21), so regenerating it
  would not reproduce Serbia and Montenegro's case there; the `2008-15`
  roster is script-path and would get no mark.
* **Ruling 3 is not implemented**: the 14 YAML mapping keys that serve
  `Manquant` as `False` (10) or `Other` (4) (`yaml_mappings.json`), and the
  `Non-concerné` tier-B record.
* **Ruling 5 (acquisition scan) is not built** (§5.6).
* **Queued migrations** (§9.3): Niger community prices (#1088), Niger
  2011-12 `crop_production` (#865), Mali `people_last7days` hours,
  CotedIvoire `stata_missing_map`.
* **A `null` in `value_labels` cannot be checked on a label read**
  (second review, finding 4): there a code with no label and a code whose
  label is not stated look the same.  Documented; a wrong stated text
  warns.
* **Four mutants still survive** (first vs last mask, smaller report,
  Malawi Module D decode, `_pick_up_stamp`); none changes a served value.
* **Two counting residuals**, neither of which changes a served value:
  a label shared by two codes (GhanaSPS 2009-10 `S1D` `sid_3i`,
  `s1d_3ii`: -9 and 99 are both "DK") is reported with `code: None`, so a
  table that reads that file both ways counts its cells twice in
  `attrs['missing_codes']`; and in an object column left by a partial
  label conversion, a float32 code stored as a Python float is not
  matched (no `decode` variable in the corpus is in that state).
* **The one-off Uganda setup errors** (8 errors, one module fixture,
  `df0963704` at `-n 12`; §10.7) were not reproduced; cause not
  established (§10.7).

### Changes after the first review

Review of `53cb61d90` (REQUEST_CHANGES).  Item numbers are the review's.

1. **Float32 codes** (`missing_codes.py`: `_stored_as`, `_narrow_float`,
   `_numeric_hits`).  Corpus: 2,685 labelled or curated codes that float32
   cannot hold, in 123 files (Serbia and Montenegro 1,972, Mali 590,
   Albania 86, Niger 35, Nigeria 2).  Cells found only in Serbia and
   Montenegro 2002: `2002 1 demography.dta` `mesecpri` 99, `roddan`
   3,898, `rodmes` 3,669 (read by `household_roster` and
   `cluster_features`) and `2002 6 education.dta` `s3` 212, `s12` 20, `s2`
   14 (read by no table); 42 `keep` variables in four 2002 files also hold
   the value (2,570 cells) and stay, as categoricals; none feeds a served
   column (the 12 in the demography file are not among `starost`, `a1`,
   `a2`, `mesecpri`, `mesto`, `rbd`, `clan`, `stratum`, `tip`).  Mali's 659 float32 9999.9 cells
   sit in float64 columns and were already covered by the listed
   `9999.900390625`.  Served change: above.  Ledger §10.4's claim that
   the five zero-report countries hold their codes "only in files no table
   reads" is corrected there.
2. **(a)** A decision whose variable is absent raises; a test reads every
   shipped decision's file name (present or sidecar) and, against S3, its
   variable.  **(b)** The label-text refusal and `value_labels`.  The 29
   shipped decisions: the 13 files that carry them decode the same cells,
   with the same reports and frames, in both read modes (`53cb61d90`
   against `23afd2fc9`).
3. **Household identifiers**: removed from the ledger (§10.3) and the
   Mali live test (count, items and a SHA-256 of the keys) in
   `982322024`, before the maintainer ruled them not personal data; the
   change stays.
4. **Wording**: Mali `CONTENTS.org` now states the Wave-API changes; this
   body gains "What is served differently".
5. **Distinct counting** (`summary`).  Nigeria `sample` 36,362 -> 18,181,
   `cluster_features` 36,362 -> 18,181, `individual_education` 8,238 ->
   4,119, `plot_inputs` 574 (was 1,148 summed); Niger `plot_inputs` 18 ->
   9, `crop_production` 16 -> 8.  Hash probe for this edit alone: 0 / 0 / 0.
6. **Mutations**: above; one survived (a top-level list of mappings) and
   gained a test.  Three try/except skips in two existing fixtures now
   re-raise a missing-code refusal instead of skipping on it
   (`23afd2fc9` narrowed them to `OSError`; `1a18e3595` restored the
   environmental skips, which a credential-less `RuntimeError` needs).
7. **Index key**: stated under Rulings and What remains.
8. `load_decisions` refusals; documentation; `legacy_probe.py` reads with
   `missing_codes=False`.

After the round, two more changes:

* **Residence ruling** (maintainer, 2026-12-18; `7c688dee3`).  Item 1's
  fix turned Serbia and Montenegro's 99 refusals into NA, which the roster
  filter read as "not asked" (8,934 -> 8,923 households).  The read now
  marks them (`ResidenceMissingCode`) and they count as present:
  `household_characteristics` is frame-equal to base again.  §10.9.
* **Merges of `af21638a8`** (`7ded8af11`, with the native read on its new
  `derivation_inputs` route in `745e70598`) **and `5f4dfd09b`**
  (`f4d9904fc`).  Measurements in this body are against `af21638a8`, with
  Senegal and the hash probe re-taken against `5f4dfd09b` (see "What is
  served differently" for why the rest carry over).

🤖 Generated with [Claude Code](https://claude.com/claude-code)

### Changes after the second review

Review of `c217d35b2` (approved, with findings).  Item numbers are the
review's.  One commit each; no served value moves.

1. **A code meaning only "not applicable" is not marked** (`9d53667a4`).
   `decode` records, in its mask's `attrs` (`SKIP_ONLY_ATTR`), the cells
   decoded only as `skip`; `residence_mark` leaves them out.  A code with
   `skip` and another meaning is still marked.  No live instance, and the
   change can only remove marks.  In the head root built at `7c688dee3`,
   only Serbia and Montenegro's two `household_roster` parquets (2002 and
   `var/`) carry `ResidenceMissingCode`, with 99 marked, of 135 roster
   parquets in 35 countries; those 99 are refusals, and at `5a7c7a9fc`
   Serbia and Montenegro stays 99 / 8,934 / 27,733.  By config: of the 73
   YAML residence sources (26 countries), only Serbia and Montenegro's 2002
   `mesecpri` and 2003 `mes` have a decode entry, both `refusal` (23
   sources are in countries with no entry at all, and 32 name files with
   no entry); none of the corpus's 34 skip-only decode entries (Albania
   2003, GhanaLSS, Malawi, Niger 2018-19, Panama 2003) is named by the 12
   scripts that build a residence column (a name search).
2. **The report survives the cache, tested** (`12f74e4ca`):
   `tests/test_gh1983_warm_replay.py` builds a synthetic country cold and
   reads it in fresh processes through the L2-country read, the
   `assume_cache_fresh` read and the wave tier, over both write routes,
   asserting `attrs['missing_codes']` on `food_acquired` and
   `food_quantities`.
3. **`pair:` is documentation** (`1ccd443ad`): the guide says so, and a
   config test ties each `separate-amount` decision to a hook that calls
   `separate_amount`, in both directions (Mali 2014-15 today).
4. **A wrong stated `value_labels` text warns** (`ba58bdbd8`):
   `ValueLabelWarning` names the label text nothing explains.  Chosen over
   documenting the gap because it runs only for a decision with
   `value_labels` (none shipped), so it fires nowhere today.  It also
   fires when the stated text is right and the file holds no cell of the
   code (a label read cannot tell the two apart); a test pins that and the
   guide says it (`48715a9ab`).  The `null` case is documented as
   unchecked.  The guide also says to pass `residence_mark` the mask as
   collected, since `SKIP_ONLY_ATTR` holds row positions.
5. **Guide** (`43aa39888`): a code listed alone keeps a round float32
   value (99999999 alone decodes an ordinary 100,000,000 in a float32
   column); and a decision with several codes is refused on a label read
   while one is unlabelled and absent, until it is stated as `null`.

Not in this round: the Mali 2014-15 `s01q11` 'Manquant' and Peru 1994
`b08` 99 residence answers, which wait on a maintainer ruling (What
remains).

## §12 Follow-ups to the third review (branch `feature/1983-followups`, 2026-12-19)

PR #2155 was approved at exactly `44b17e80e`.  The third review's
findings are fixed on a new branch cut from that head, one commit each.

| # | finding | commit | mutant | result |
|---|---|---|---|---|
| 1 | `_warn_unmatched_label` (wording only) was in every build fingerprint | `c031e3b08`: added to `_EXCLUDED_CALLABLES`; the exclusion test names it | no-op in it | 456 / 1,909 / 40 / 112 moved at `44b17e80e`; 0 / 0 / 0 / 0 after |
| 2 | no test of a residence column with a skip code and a refusal | `3d150142f`: 98 = skip, 99 = refusal; only the 99 is marked, household counts 2 | `(hit & ~answered[col])` -> `(hit & False)` | fails (98 marked, counts 3) |
| 3 | `_replay_prepared_missing_codes` untested | `baaa12a4f`: two stamped parquets; one report filed once, `from_cache`, wave filter applied | bare `return` at its top | fails |
| 4a | `found` unpinned | `45835c4df`: numeric match outside `when:` finds the code, no warning | `found` after `when:`; numeric match ignored | both fail |
| 4b | hook test pinned Mali 2014-15 | `45835c4df`: non-empty check | | |
| 4c | `data_info.yml` note silent on "not applicable" | `45835c4df`: says it is left unmarked | | |

Not touched: the `data_info.yml` "Served under THE RULE today" list (a
#2172 follow-up).

**Cache** (stash-probe trees, all 456 tables / 1,927 waves / 40 build
fingerprints / 169 import fingerprints):

| change | tables | waves | btf | fif |
|---|---|---|---|---|
| `44b17e80e` -> `c031e3b08` (the exclusion) | 456 | 1,909 | 40 | 112 |
| `c031e3b08` -> `45835c4df` (tests, guide, `data_info.yml`) | 0 | 0 | 0 | 0 |
| `44b17e80e` -> `45835c4df` | 456 | 1,909 | 40 | 112 |
| no-op in `_warn_unmatched_label` at `44b17e80e` | 456 | 1,909 | 40 | 112 |
| the same no-op at `45835c4df` | 0 | 0 | 0 | 0 |
| positive control, no-op in `residence_mark` at `45835c4df` | 456 | 1,909 | 40 | 64 |
| negative control, no-op in `summary` at `45835c4df` | 0 | 0 | 0 | 0 |

The 18 other waves have no hash on either side.  The exclusion moves every
hash once, like any change to `decode`'s closure; it costs no second
re-warm only if it ships in the same release as #2155.

**Served values**, cold, private roots, `44b17e80e` against `45835c4df`:
Serbia and Montenegro `household_roster` (27,752 rows; 99 marked, 99
`MonthsSpent` NA) and Mali `food_acquired` (427,228 rows) are frame-equal,
with equal columns, index, dtypes, attrs (`missing_codes` included: 7,666
and 1,238 cells) and warnings.

**Tests** at `45835c4df` (`-n 6 --dist=loadfile`, BLAS pinned,
`LSMS_BUILD_WORKERS=1`, private root): the six missing-code files,
`test_feature_attrs_carriers.py`, `test_build_transform_hash.py`,
`test_tests_package_not_shadowed.py`, `test_categorical_mapping_resolution.py`,
`test_schema_consistency.py`, `test_no_build_input_in_contents_org.py`,
`test_windows_portability.py`, `test_native_sentinel_audit.py`,
`test_pr_docs_lane.py`, `test_api_discoverability.py`,
`test_feature_canonical_index.py`, `test_gh1455_no_cache_reducer.py`:
**935 passed, 4 skipped, 0 failed**.  The skips: three
`test_feature_canonical_index.py` cases need three warm caches of a plot
table, and one identity check needs `LSMS_EXPECTED_ROOT`; with it set,
`test_categorical_mapping_resolution.py` is 43 passed.
`gen_data_method_docs.py --check` and `api_surface_audit.py` exit 0.
`git diff --check 44b17e80e..HEAD` is clean; no closing keyword; no
`.parquet` under `lsms_library/countries`.

### PR body draft

**issue 1983: follow-ups to the third review of PR #2155**

Follows PR #2155.  Addresses #1983.

Four small changes the third review of #2155 asked for.  No served value
changes.

- **The `ValueLabelWarning` wording leaves the build fingerprint.**
  `missing_codes._warn_unmatched_label` only words the warning, but `decode`
  reaches it, so rewording the message re-warmed every cached table (a
  no-op in it moved 456 of 456 table hashes).  It is now in
  `_build_registry._EXCLUDED_CALLABLES`, and a later edit to it moves 0.
- **Two tests close gaps in #2155's coverage.** One covers a residence
  column holding both a "not applicable" code and a refusal: only the
  refusal is marked and counted. The other covers the prepared-Make
  replay (`_replay_prepared_missing_codes`), which `LSMS_BUILD_BACKEND=make`
  uses: it delivers the stamped reports.
- **Nits.** A test pins when a stated `value_labels` code counts as found
  (numeric cells count, before `when:`). The `separate-amount` hook test
  no longer pins Mali 2014-15. The `ResidenceMissingCode` note in
  `data_info.yml` says a "not applicable" code is left unmarked.

**Cache cost: this must ship in the same release as #2155.**  Adding the
exclusion moves every hash once: 456 of 456 tables, 1,909 of 1,927 waves,
40 of 40 build fingerprints and 112 of 169 import fingerprints, against
`44b17e80e`.  #2155 already re-warms the corpus. In the same release,
users pay one re-warm. In a later release, they pay a second.  The tests,
guide and `data_info.yml` edits move nothing.

**Served values.**  Cold, against `44b17e80e`: Serbia and Montenegro
`household_roster` and Mali `food_acquired` are frame-equal, with equal
attrs and warnings.

**Tests.**  Each new test fails under the edit it guards:
- skip-only cells of a mixed column treated as answered;
- a bare `return` in the prepared replay;
- `found` taken after `when:`, or ignoring the numeric match;
- the exclusion removed.

935 passed, 0 failed, over the missing-code files and the whole-tree
checks. The docs and API audits pass.

🤖 Generated with [Claude Code](https://claude.com/claude-code)
