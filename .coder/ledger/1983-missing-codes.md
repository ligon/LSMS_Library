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
blank quantity all lack a unit).  Not implemented.
