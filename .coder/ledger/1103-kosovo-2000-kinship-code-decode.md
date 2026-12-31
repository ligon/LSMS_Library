# Prior-Art Ledger — GH #1103 (`Kosovo 2000` `household_roster` kinship code decode)

> Per-task ledger. Inherits the repo §0 baseline in `STANDING.md`.

**Search tier used:** ripgrep + git (floor).

## §1 Task, restated
`Kosovo` (`2000` wave, single wave in the repository) serves `household_roster` via the YAML path in `lsms_library/countries/Kosovo/2000/_/data_info.yml` reading `../Data/POP.dta`. Although `data_info.yml` already defined integer `mapping:` dicts for `Sex` (`s1a_q02`, `1..2`), `Relationship` (`s1a_q03`, `1..15`), and `Marital` (`s1a_q06`, `1..6`), the block omitted `converted_categoricals: false`. Consequently `Wave.grab_data` read `POP.dta` with `convert_categoricals=True`, receiving Stata's 8-character truncated value labels (`'Son/Daug'` for both code `3` Son/Daughter and code `8` Son/Daughter-in-law; `'Father/M'` for both code `6` Father/Mother and code `11` Father/Mother-in-law; `'Brother/'` for code `9` Brother/Sister-in-law; `'Niece/Ne'` for code `5`; `'Other re'` for code `12`). Setting `converted_categoricals: false` on `household_roster` activates the integer code maps directly (matching `cluster_features` right above it, GH #2602), restoring full questionnaire labels from `hheng.pdf` so `_expand_kinship` resolves every code through clean entries in `lsms_library/categorical_mapping/kinship.yml`, and allowing retirement of the 5 dead Kosovo-only truncated keys (`Wife/Hus`, `"Sister/B"`, `Grandfat`, `Niece/Ne`, `Other Re`) while retaining the 4 8-character truncated keys still emitted by `India` `1997-98` (`Father/M`, `Son/Daug`, `"Brother/"`, `Grandchi`) under `# --- India IHDS variants (truncated 8-char .dta labels) ---`.

## §2 Existing machinery (this task's area)

| symbol | path:line | what it does | tested? | reuse / extend / new |
|--------|-----------|--------------|---------|----------------------|
| `Wave.grab_data` (`convert_cat`) | `lsms_library/country.py:3351` | sets `convert_categoricals = (data_info_dic.get('converted_categoricals') is None)` before calling `df_data_grabber` | yes (`tests/test_gh2602_kosovo_municipality.py`) | reuse |
| `_expand_kinship` / `_load_kinship_map` | `lsms_library/country.py:13617-13698` | Kroeber decomposition `Relationship -> (Generation, Distance, Affinity)` via `categorical_mapping/kinship.yml` (`label.strip().title()` then raw fallback) | yes (`tests/test_kinship_yml_hygiene.py`, `tests/test_kinship_affinity_conflation.py`) | reuse |
| `Wave._input_hash` / `Country._table_cache_hash` | `lsms_library/country.py:2531`, `7026` | hashes wave `data_info.yml` and build-time `.org` inputs; deliberately excludes read-time `kinship.yml` | yes (`tests/test_build_transform_hash.py`) | reuse |
| `cluster_features` in Kosovo 2000 `data_info.yml` | `lsms_library/countries/Kosovo/2000/_/data_info.yml:4-19` | sets `converted_categoricals: false` to decode 8-char truncated Stata labels (`s0i_q07`, `s0i_q09`) from integer codes (GH #2602) | yes (`tests/test_gh2602_kosovo_municipality.py`) | reuse pattern |
| `household_roster` in Kosovo 2000 `data_info.yml` | `lsms_library/countries/Kosovo/2000/_/data_info.yml:21-65` | already defines integer `mapping:` dicts for `Sex` (`1..2`), `Relationship` (`1..15`), and `Marital` (`1..6`) | yes (new `tests/test_gh1103_kosovo_2000_kinship.py`) | extend (add `converted_categoricals: false`) |

## §3 Definitions & conventions in force
- **Canonical `household_roster` schema & Kroeber tuples**: `lsms_library/data_info.yml:826-869` and `STANDING.md §3` (`Generation`, `Distance`, `Affinity` are `api_derived: true`; `Other relative` -> `[null, null, consanguineal]` per GH #698/#797; `Niece/Nephew` -> `[-1, 1, consanguineal]`; in-laws -> `affinal`; `Tenant` -> `[0, 0, guest]`; bare `Other` -> `[0, 0, unrelated]`).
- **`kinship.yml` hygiene rules**: `lsms_library/categorical_mapping/kinship.yml:1-85` and `tests/test_kinship_yml_hygiene.py` (no unreachable shadowed keys, no duplicate keys, no dead source-truncation artefacts once decoded by code, cf. GH #801 / #974).
- **Kosovo 2000 survey idiosyncrasies**: `lsms_library/countries/Kosovo/_/CONTENTS.org` (single wave `'2000'` at lines 6–8, 2,880 households / 360 PSUs at lines 119–122 and 259–262; 8-byte Stata label truncation also documented for `ID.dta` municipality codes `s0i_q07` at lines 257–277 under GH #2602).
- **Questionnaire authority**: `Kosovo/2000/Documentation/hheng.pdf`, Part A Household Roster (p. 3), columns 2 (`Sex`: `1=Male, 2=Female`), 3 (`Relationship to Head`: `1..15`), and 6 (`Marital Status`: `1..6`).

## §4 Invariants & assumptions
- **Per `STANDING.md §4`**: Sanctioned IO (`Country`, `Feature`, `get_dataframe`, `countries_root`), cached parquets store pre-finalize data, read-time transforms (`_expand_kinship`, `_enforce_canonical_spellings`) run on every read and are excluded from `Wave._input_hash` / `Country._table_cache_hash`.
- **`converted_categoricals: false` applies table-wide to all columns in `POP.dta`** read by `household_roster`:
  - `psu`, `hhid`, `s1a_q05` (`Age`) carry no Stata value labels and are identical under `False` vs `True`.
  - `s1a_q00` (`pid`) carries only a sentinel label `{99: 'No more'}` that does not occur in the 17,917 rows (`s1a_q00` is identical under `False` vs `True`).
  - `s1a_q02` (`Sex`) takes only codes `{1, 2}` (0 nulls), mapped to `Male`/`Female` (then canonicalized to `M`/`F` by `_enforce_canonical_spellings`).
  - `s1a_q03` (`Relationship`) takes codes `{1..12, 14, 15}` (code `13` Servant has 0 rows; 0 nulls), all 15 mapped to full labels matching `hheng.pdf` and already present in `kinship.yml`.
  - `s1a_q06` (`Marital`) takes only codes `{1..6}` (0 nulls), all 6 already mapped in `data_info.yml`; retaining its existing mapped strings (`Married`, `Living t`, `Living a`, `Divorced`, `Widow/er`, `Never ma`) keeps `Marital` strictly invariant under `#1103`.
- **Dead-key retirement scope**: 5 of the 9 keys in the former Kosovo truncated block (`Wife/Hus`, `"Sister/B"`, `Grandfat`, `Niece/Ne`, `Other Re`) are emitted by no country's `data_info.yml`, `categorical_mapping.org`, or wave scripts; the remaining 4 (`Father/M`, `Son/Daug`, `"Brother/"`, `Grandchi`) ARE live Stata 8-char value labels on `India/1997-98/Data/SECT01A.DTA` `v01a03` (8,664 of 14,493 rows) and are retained under `# --- India IHDS variants (truncated 8-char .dta labels) ---`. Kazakhstan 1996 `mapping.py` maps lowercase truncated prefixes (`father/m`, `son/daug`, etc.) to full labels before `_expand_kinship` runs.
- **Cache-hash scope**: Editing `Kosovo/2000/_/data_info.yml` invalidates only Kosovo's wave cache hash; removing dead keys from `kinship.yml` moves 0 cache hashes outside Kosovo.

## §5 Reuse decision

| quantity | decision (reuse / extend / new) | reason |
|----------|--------------------------------|--------|
| Decode `POP.dta` by integer code | reuse (`converted_categoricals: false`) | Existing `Wave.grab_data` flag already used by `cluster_features` in the same file (`#2602`) and paired with existing integer `mapping:` dicts |
| Kinship tuple lookup for codes `1..15` | reuse (`_expand_kinship` + `kinship.yml`) | All 15 decoded English labels already resolve cleanly in `kinship.yml` with zero new keys needed |
| Regression & held-data verification | new (`tests/test_gh1103_kosovo_2000_kinship.py`) | Pins `converted_categoricals: false`, clean `kinship.yml` resolution for Kosovo (15 codes) and India (10 `v01a03` labels + cold build), absence of the 5 retired Kosovo-only keys, zero non-Kosovo cache-hash impact, and exact `s1a_q03` code-to-tuple counts |

## §6 Open questions for the human
- `Kosovo/2000/_/data_info.yml` maps `Marital` (`s1a_q06`) codes `2`, `3`, `6` to the 8-char Stata truncations (`Living t`, `Living a`, `Never ma`) and `4` to `Divorced` (vs. `hheng.pdf` p. 3: `Living together`, `Living apart but not separated`, `Divorced or separated`, `Never married`). Kept invariant here so `#1103` touches only `Relationship`/kinship; revisit if a future issue harmonizes `Marital` spellings across countries.

---
### Phase 3 — verification (fill at task end)
- `Kosovo/2000/_/data_info.yml::household_roster` — OK (anchored on §2, §4): added `converted_categoricals: false` so `s1a_q02`, `s1a_q03`, and `s1a_q06` decode via their existing integer `mapping:` dicts; `Sex`, `Age`, `Marital`, and index keys are unchanged, while `s1a_q03` codes `1..15` now serve uncollided full labels.
- `lsms_library/categorical_mapping/kinship.yml` — OK (anchored on §3, §4): deleted the 5 dead Kosovo-only truncated keys (`Wife/Hus`, `"Sister/B"`, `Grandfat`, `Niece/Ne`, `Other Re`) while keeping `Father/M`, `Son/Daug`, `"Brother/"`, and `Grandchi` under `# --- India IHDS variants (truncated 8-char .dta labels) ---`; all 15 Kosovo labels and all 10 India `1997-98` `v01a03` labels resolve with 0 warnings and 0 cache-hash movement outside Kosovo.
- `lsms_library/countries/Kosovo/_/CONTENTS.org` — OK (anchored on §3): documented `2000/Data/POP.dta` 8-byte Stata label truncation on `s1a_q03` and `converted_categoricals: false` integer code decoding from `hheng.pdf` p. 3 (`GH #1103`), with zero real household/PSU IDs.
- `tests/test_gh1103_kosovo_2000_kinship.py` — OK (anchored on §4, §5): offline unit tests and held-data `@pytest.mark.requires_s3` checks pass on `Country('Kosovo').household_roster()`, `Feature('household_roster')(['Kosovo'])`, and a cold `Country('India').household_roster()` build in an isolated `LSMS_DATA_DIR`.
