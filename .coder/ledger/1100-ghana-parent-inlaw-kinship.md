# Prior-Art Ledger — GH #1100 (Ghana Parent-or-Parent-in-Law Kinship Pre-Ruling Audit)

> Per-task ledger for GH #1100. Inherits the repo §0 baseline in `STANDING.md`
> — cites `STANDING.md`, `CLAUDE.md`, `lsms_library/data_info.yml`,
> `lsms_library/countries/GhanaLSS/_/CONTENTS.org`, and
> `lsms_library/countries/GhanaSPS/_/CONTENTS.org` rather than re-copying.

**Search tier used:** ripgrep + git (floor); direct read-only inspection of
`GhanaLSS` (all 7 waves: `1987-88`..`2016-17`) and `GhanaSPS` (all 3 waves:
`2009-10`, `2013-14`, `2017-18`) raw roster sources, held GLSS5–7
questionnaires, and `categorical_mapping` / `kinship.yml` tables.

## §1 Task, restated
Produce a pre-ruling read-only diagnostic and `#797` kinship simulation for GH
`#1100` covering the `2,962` household-roster persons across six Ghana waves
(`GhanaLSS` GLSS5–7: `2005-06`, `2012-13`, `2016-17`; `GhanaSPS` Waves 1–3:
`2009-10`, `2013-14`, `2017-18`) whose survey instruments record a single
conflated `"Parent/Parent-in-law"` code (code `5`) that country-level
`_/categorical_mapping.org` `#+name: relationship` tables currently relabel to
`Preferred Label = 'Parent'` before `_expand_kinship`, serving Kroeber tuple
`[1, 0, 'consanguineal']` instead of the GH `#698` affinity-only conflation
tuple `[1, 0, null]`. Compare all 10 Ghana waves (`GhanaLSS` GLSS1–4 separate
codes vs GLSS5–7 & `GhanaSPS` W1–3 conflated codes), count, as exploration
only, how often the head's or spouse's father/mother person-number fields
(`s1q15`/`s1q19`, `s1d_17ii`/`s1d_20ii`, `fatherid`/`motherid`) name a code-`5`
person, and simulate the `#797` `Preferred` vs `Comparable` interaction
(Option A vs Option B1 vs Option B2) without mutating any existing config,
`kinship.yml` or `CONTENTS.org`.

## §2 Existing machinery (this task's area)

| symbol | path:line | what it does | tested? | reuse / extend / new |
|--------|-----------|--------------|---------|----------------------|
| `_categorical_key_column` | `lsms_library/country.py:1648` | Single canonical key-column resolver for categorical mapping tables (`#+key:` -> first non-reserved column excluding target; GH `#928`) | `tests/test_label_selection.py` | reuse |
| `Country._apply_categorical_mappings` | `lsms_library/country.py:5874` | Auto-applies `#+name: relationship` table (`Original Label` -> `Preferred Label` or `Comparable Label` via `labels={'Relationship': 'Comparable'}`) at API time | `tests/test_finalize_order_797.py`, `tests/test_label_selection.py` | reuse (read-only simulation) |
| `Country._finalize_result` | `lsms_library/country.py:6385` | Post-read pipeline enforcing GH `#797` order: `Relation->Relationship`, `_apply_categorical_mappings`, then `_expand_kinship` | `tests/test_finalize_order_797.py` | reuse |
| `_load_kinship_map` / `_expand_kinship` | `lsms_library/country.py:13617` / `13629` | Loads `categorical_mapping/kinship.yml` and maps `Relationship` (`strip().title()` first, then raw stripped) to `(Generation, Distance, Affinity)` | `tests/test_kinship_*.py`, `tests/test_finalize_order_797.py` | reuse (non-mutating override wrapper for simulation) |
| `GhanaLSS/_/categorical_mapping.org::relationship_glss1` & `relationship` | `lsms_library/countries/GhanaLSS/_/categorical_mapping.org:45` & `135` | GLSS1/2 14-code decode (`5=Parent`, `10=Father/mother in-law`) and 7-wave `Original -> Preferred / Comparable` harmonization table | `tests/test_finalize_order_797.py` (synthetic contract) | reuse (read-only; no mutation) |
| `GhanaLSS/{1991-92,1998-99}/_/categorical_mapping.org::relationship` | `lsms_library/countries/GhanaLSS/1991-92/_/categorical_mapping.org:58`, `1998-99/_/categorical_mapping.org:87` | GLSS3/4 9-code decode (`5=Father/mother`; parents-in-law sit inside `6=Relative of head or head's spouse -> Other relative`) | wave roster builds | reuse (read-only) |
| `GhanaSPS/_/categorical_mapping.org::relationship` | `lsms_library/countries/GhanaSPS/_/categorical_mapping.org:1032` | 3-wave GSPS `Original -> Preferred / Comparable` harmonization table mapping three parent/parent-in-law spellings onto `Parent` | wave roster builds | reuse (read-only; no mutation) |
| `categorical_mapping/kinship.yml` | `lsms_library/categorical_mapping/kinship.yml:53-71` & `673-687` | Documents `#698` affinity-only `[G, D, null]` rule and explicitly flags Ghana's upstream `Parent` relabeling for its own ruling (`#1100`) | `tests/test_kinship_affinity_conflation.py`, `tests/test_kinship_yml_hygiene.py` | reuse (read-only; no mutation) |
| `local_tools.get_dataframe` / `paths.countries_root` | `lsms_library/local_tools.py:2506`, `lsms_library/paths.py` | Sanctioned L1 reader and country-root resolver (per `STANDING.md §2/§4`) | core IO test suite | reuse |
| `_ghana_parent_inlaw_kinship_audit` | `lsms_library/_ghana_parent_inlaw_kinship_audit.py` | Unimported read-only GH `#1100` 10-wave native audit, exploratory parent person-number counts, and `#797` Option A/B1/B2 simulation module | `tests/test_gh1100_ghana_parent_inlaw_kinship.py` | new (diagnostic-only, 0 hash movement) |

## §3 Definitions & conventions in force
- **Kinship decomposition & `#698` affinity-only conflation rule**:
  `STANDING.md §3`, `lsms_library/categorical_mapping/kinship.yml:53-71`, and
  `tests/test_kinship_affinity_conflation.py:1-25` — a survey code naming a
  determinate generation and collateral distance without distinguishing blood
  from marriage (`"X of head or spouse"` or `"X or X-in-law"`) is filed
  `[G, D, null]` (Affinity unknown, `pd.NA`), never modal `'consanguineal'`.
- **GH `#797` relabel-before-kinship contract**:
  `lsms_library/country.py:6530-6554` and `tests/test_finalize_order_797.py` —
  `_apply_categorical_mappings` runs BEFORE `_expand_kinship` on every read
  (L2 parquets preserve pre-finalize strings), so `kinship.yml` sees whichever
  variant (`Preferred Label` or `Comparable Label`) the caller selected.
- **Categorical key resolution**:
  `lsms_library/country.py:1648` (`_categorical_key_column`) — always resolve
  key columns via `_categorical_key_column`, never positional column indexing.
- **Ghana shared 15-label Preferred / 8-label Comparable vocabulary**:
  `lsms_library/countries/GhanaLSS/_/CONTENTS.org:3517-3625` and
  `lsms_library/countries/GhanaSPS/_/CONTENTS.org:2287-2321` — shared across
  `GhanaLSS` and `GhanaSPS` (note two pre-existing `CONTENTS.org` discrepancies
  documented in the evidence report: `GhanaLSS/_/CONTENTS.org:3622` says `17`
  labels where `15` are served, and `GhanaSPS/_/CONTENTS.org:753` still states
  `'Other relative' -> [0, 0, consanguineal]` whereas `kinship.yml` serves
  `[null, null, consanguineal]` since `3069ef80`).
- **Sanctioned IO & privacy**:
  `STANDING.md §4` — `Country`, `Feature`, `local_tools.get_dataframe`,
  `countries_root`, `_categorical_key_column` only; zero real household IDs in
  tracked files or audit outputs.

## §4 Invariants & assumptions
- All `STANDING.md §4` invariants apply (sanctioned IO, pandas 3.0 compliance,
  `encoding="utf-8"` on text reads, no hardcoded `files("lsms_library")/"countries"`).
- **Zero cache-hash movement**: No tracked country config (`CONTENTS.org`,
  `categorical_mapping.org`, `data_info.yml`, `mapping.py`), `kinship.yml`, or
  existing `lsms_library/` runtime file is edited. The new diagnostic module
  `lsms_library/_ghana_parent_inlaw_kinship_audit.py` is unimported by
  `lsms_library/__init__.py`, `country.py`, `_build_registry.py`, and all
  country modules (AST and closure tests), so it enters no build fingerprint.
  The hash test runs in one tree; it is not a before/after comparison.
- **The parent person-number counts are not links.** The parent fields' wording,
  skip rules and special codes, duplicate person numbers, and households with no
  head or several spouses are not checked; `GhanaLSS/_/CONTENTS.org` records two
  1991-92 households with no code-1 row. The GhanaSPS W2–3 background join is
  checked one-to-one. The conflation itself rests on the instruments' wording:
  code `5` is labelled parent *or* parent-in-law in all six source files.
- **Structural guard caveat in `tests/test_kinship_affinity_conflation.py`**:
  `_mixes_blood_and_in_law("Parent/Parent-In-Law")` currently returns `False`
  because splitting on `/` produces `["Parent", "Parent-In-Law"]`, which matches
  the distributive gendered-pair exemption (`Father/Mother-In-Law`). A future
  implementation PR adding `"Parent/Parent-In-Law": [1, 0, null]` to
  `kinship.yml` should also tighten `_mixes_blood_and_in_law` so repeated-stem
  forms (`X/X-in-law`) are recognized as blood-or-in-law mixes.
- **GLSS1/GLSS2 `sample()` cover-gap dependency**:
  `GhanaLSS/{1987-88,1988-89}/_/mapping.py::_COVER_GAP_SOURCES` reads
  `('Y01A.DAT', 'Y12A.DAT', 'Y12B.DAT')`. In L1 slices where `Y12A.DAT` /
  `Y12B.DAT` are absent, `GhanaLSS.household_roster()` emits
  `SampleUnavailableWarning` and returns all `246,594` rows without `v`
  (index `['i', 't', 'pid']`), which causes `Feature('household_roster')` to
  exclude `GhanaLSS` for divergent index shape while wave-level
  `Country('GhanaLSS')[w].grab_data('household_roster')` reads all 7 waves
  directly with `['t', 'v', 'i', 'pid']`.

## §5 Reuse decision

| quantity / behavior | decision (reuse / extend / new) | reason |
|---------------------|--------------------------------|--------|
| Raw roster source reads across 10 waves | reuse `local_tools.get_dataframe` & `countries_root` | `STANDING.md §4/§5` sanctioned IO |
| Pre-finalize wave rosters & served country rosters | reuse `Country`, `Wave.grab_data`, `Feature` | `STANDING.md §2/§5` |
| Categorical key resolution & relabeling | reuse `country._categorical_key_column` & `Country._apply_categorical_mappings` | `STANDING.md §2` / GH `#928` / `#797`; avoids reimplementing replace-dict rules |
| Kinship expansion under `#1100` ruling simulation | extend `_expand_kinship` / `_load_kinship_map` via non-mutating `expand_kinship_with_overrides` | `_expand_kinship` reads cached `kinship.yml` directly; pre-ruling simulation must test `"Parent/Parent-In-Law": [1, 0, null]` without mutating `kinship.yml` or the LRU cache |
| 10-wave native audit, exploratory parent person-number counts, `#797` Option A/B1/B2 simulation | new (`lsms_library/_ghana_parent_inlaw_kinship_audit.py`) | Read-only diagnostic specific to GH `#1100`, matching existing `_erhs_1995_sugar_unit_audit.py` / `_tanzania_muac_audit.py` pattern with 0 hash impact |

## §6 Open questions for the human
No option below has been ruled on, adopted or rejected. The counts cover
parent-family labels only; other labels were not compared.

- **Ruling needed on `Comparable Label` for GH `#1100`**:
  - **Option A** (`Preferred = 'Parent/parent-in-law'`, `Comparable = 'Parent'`):
    Serves `Affinity = <NA>` on all `2,962` rows of the default
    `household_roster()` and keeps one `Comparable` parent label, but `labels={'Relationship':
    'Comparable'}` still re-expands `Parent` to `[1, 0, 'consanguineal']` on
    `2,992` non-pure-consanguineal rows (`2,962` conflated + `30` GLSS1/2
    parents-in-law).
  - **Option B2** (`Preferred = 'Parent/parent-in-law'`, `Comparable =
    'Parent/parent-in-law'` for all parent/parent-in-law rows across all 10
    waves, adding an explicit `Parent | Parent | Parent/parent-in-law` row to
    `GhanaLSS`): Keeps one `Comparable` parent label and never serves `'consanguineal'` on pooled parent/in-law rows (`Affinity =
    <NA>` on all `3,983` pooled rows), at the cost of also setting `Affinity =
    <NA>` on GLSS1–4's `991` blood-parent rows under `Comparable` (and
    revisiting the `#797` test's invented example where `Parent-in-law -> Parent`
    yields `'consanguineal'`).
  - **Option B1** (`Comparable = 'Parent/parent-in-law'` only on conflated +
    in-law rows, leaving GLSS1–4 blood `Parent` as `'Parent'`): Keeps the
    `991` known blood parents `'consanguineal'`, and splits `Comparable` into two
    parent labels (`Parent` in GLSS1–4 vs `Parent/parent-in-law` in GLSS5–7 and
    `GhanaSPS`). The author of this audit prefers A or B2 for that reason; it is
    a preference, not a decision.
  - Under every option GLSS3/4's parents-in-law stay in `Relative of head or
    head's spouse`, so the pooled parent category still differs in membership.

---
### Phase 3 — verification (fill at task end)
- `lsms_library/_ghana_parent_inlaw_kinship_audit.py` — `OK (anchored on §2, §3, §4, §5)`:
  unimported read-only diagnostic module using sanctioned IO only
  (`Country`, `Feature`, `local_tools.get_dataframe`, `countries_root`,
  `country._categorical_key_column`), non-mutating simulation over
  `Country._apply_categorical_mappings` and `_load_kinship_map`.
- `tests/test_gh1100_ghana_parent_inlaw_kinship.py` — `OK (anchored on §2, §3, §4)`:
  synthetic offline tests for `_expand_kinship`, `#797` Option A/B1/B2
  relabel-then-expand paths, parent person-number counts, AST /
  `_BUILD_TRANSFORMS` closure checks, plus `@pytest.mark.requires_s3` held-data tests
  pinning all 10 Ghana waves (`2,457` `GhanaLSS` + `505` `GhanaSPS` = `2,962`
  conflated; `991` GLSS1–4 blood parents; `30` GLSS1–2 parents-in-law), and
  comparing the baseline simulation with the served rosters of both countries
  under both label variants, and with `Feature('household_roster')`.
