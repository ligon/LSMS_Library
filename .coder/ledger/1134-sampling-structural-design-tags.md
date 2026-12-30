# Prior-Art Ledger — GH #1134 (`sampling.yml` Structural Design-Tag Evidence Inventory & Freeze-Rule Audit)

**Search tier used:** ripgrep + git floor (source-free config/documentation audit; no microdata `.dta` reads).

## §1 Task, restated
Audit all countries registered in `lsms_library` (`ll.countries()`, currently 38 countries across 148 waves, plus 11 non-`data_scheme.yml` directories under `countries_root()`) for their `_/sampling.yml` design-record coverage, verify bidirectional freeze compliance of `lsms_library.sampling.DESIGN_TAGS` on `development`, and inventory verbatim sampling-design evidence already recorded in `countries/{C}/_/CONTENTS.org` and `_/population.yml` (cross-checked against `.coder/sampling/fingerprint.csv`) to determine which structural `design_tag` values are ready to land under `@ligon`'s 2026-10-19 Option B ruling (*one tag at a time, only together with the first evidenced record that uses it, with its reason written in `sampling.py`*). Deliver an unimported read-only diagnostic and validator module (`lsms_library/_sampling_structural_tags_audit.py`) plus deterministic tests (`tests/test_gh1134_sampling_structural_design_tags.py`) moving zero cache hashes.

## §2 Existing machinery (this task's area)
Inherits `STANDING.md` §0 baseline.

| symbol | path:line | what it does | tested? | reuse / extend / new |
|--------|-----------|--------------|---------|----------------------|
| `DESIGN_TAGS`, `NOT_STATED_SOURCE_TYPES`, `SOURCE_TYPES`, `CONFIDENCE_LEVELS` | `lsms_library/sampling.py:168-206` | Frozen controlled vocabularies for `sampling.yml` design triples | `tests/test_sampling.py` | reuse (read-only) |
| `SamplingRecord.from_config`, `sampling_records` | `lsms_library/sampling.py:553-625`, `1354-1384` | Validated immutable config reader for `countries/{C}/_/sampling.yml` | `tests/test_sampling.py` | reuse |
| `population_records` | `lsms_library/population.py` | Validated immutable config reader for `countries/{C}/_/population.yml` | `tests/test_population.py` | reuse |
| `countries_root` | `lsms_library/paths.py` | Resolves countries directory respecting `LSMS_COUNTRIES_ROOT` | framework tests | reuse |
| `extract_sampling_evidence.py` | `scripts/extract_sampling_evidence.py` | Regex sentence harvester over `population.yml` and `CONTENTS.org` | CLI utility | reuse pattern (read-only) |
| `.coder/sampling/fingerprint.csv` | `.coder/sampling/fingerprint.csv` | Pre-computed derived `sample()` screen (`n_hh`, `n_psu`, `hh_per_psu`, `wt_distinct`, ...) | read-only artifact | reuse (cross-check only, never design source) |
| `_BUILD_TRANSFORMS`, `_closure_parts` | `lsms_library/_build_registry.py` | Build-path closure fingerprinting for cache hashes | `tests/test_build_transform_hash.py` | reuse in zero-coupling tests |
| `_sampling_structural_tags_audit.py` | `lsms_library/_sampling_structural_tags_audit.py` | Unimported read-only coverage inventory, quote verifier, and Option B candidate-admission validator | `tests/test_gh1134_sampling_structural_design_tags.py` | new (read-only diagnostic) |

## §3 Definitions & conventions in force
- **Frozen vocabulary + bidirectional freeze rule**: `lsms_library/sampling.py:168-179` and `tests/test_sampling.py:157-170`. Every shipped record's `design_tag` must belong to `DESIGN_TAGS`, and every tag in `DESIGN_TAGS` must be used by at least one shipped record.
- **Design triple invariant**: `lsms_library/sampling.py:582-615`. `design_tag`, `source_type`, and `confidence` always travel together; `not-stated` is permitted only with `source_type` in `NOT_STATED_SOURCE_TYPES` (`not-found`, `derived-from-data`) and never with `design_statement` or `documentation_status`.
- **Self-vouching non-design blocks**: `lsms_library/sampling.py:451-456`. A wave entry holding only `panel`, `served_strata`, `served_strata_by_component`, `location`, and/or `geography` is a valid `SamplingRecord` with `design_tag is None`.
- **Derived data is not documentation**: `lsms_library/sampling.py:47-63` and `.coder/sampling/README.org`. `fingerprint.csv` is a screen, never a design source; it catches contradictions (such as Tajikistan 2003 having 208 clusters of 20 households despite a short summary saying "stratified random").
- **Zero cache cost of `sampling.yml`**: `lsms_library/sampling.py:107-113`. `.yml` files outside `data_scheme.yml`/`data_info.yml` are excluded from `_BUILD_INPUT_SUFFIXES`, and `attach` runs in `_finalize_result` (`_EXCLUDED_CALLABLES`).

## §4 Invariants & assumptions
- Inherits `STANDING.md` §4 (sanctioned IO only, `countries_root()`, pandas 3.0 hygiene).
- `lsms_library/_sampling_structural_tags_audit.py` MUST NOT be imported by any framework module (`__init__.py`, `country.py`, `sampling.py`, `local_tools.py`, `feature.py`, `transformations.py`), guaranteeing zero `_BUILD_TRANSFORMS` closure coupling and zero cache-hash movement.
- Existing tracked files (`lsms_library/sampling.py`, `countries/*/_/sampling.yml`, `countries/*/_/CONTENTS.org`) are NOT edited by this diagnostic/audit task; proposed YAML/org additions are staged outside git in the evidence report.
- All text reads pass `encoding="utf-8"`. No hardcoded 64-char hex cache hashes or undeclared `pytest.skip` calls appear in tests.

## §5 Reuse decision
| quantity | decision (reuse / extend / new) | reason |
|----------|--------------------------------|--------|
| Shipped `sampling.yml` loading & validation | reuse | `lsms_library.sampling.sampling_records` and `SamplingRecord.from_config` already enforce every schema invariant |
| Shipped `population.yml` inspection | reuse | `lsms_library.population.population_records` already loads validated population metadata |
| Country / wave enumeration | reuse | `lsms_library.countries()` and `Country(c).waves` are the canonical API |
| Corpus coverage matrix & Option B admission validator | new | No existing module classifies all 38 countries' waves across design/not-stated/self-vouching/unrecorded states or validates simulated Option B `DESIGN_TAGS` widening with verbatim `CONTENTS.org` quote checks |

## §6 Open questions for the human
- **Tag granularity on `multi-frame-stratified-cluster` (`Azerbaijan 1995`)**: Should three-frame unions with frame-internal self-weighting (`Baku` / `outside Baku` / `registered IDPs`) receive a dedicated `multi-frame-stratified-cluster` tag, or use `multi-stage-stratified-cluster` with the multi-frame structure recorded in `frame` + `oversamples` + `notes`?
- **EHCVM-2 cluster-panel revisits with household top-up (`Benin`, `CotedIvoire`, `Guinea-Bissau`, `Mali`, `Niger`, `Senegal`, `Togo` `2021-22`)**: Should cluster-panel revisits that top up missing households to 12 per EA reuse `two-stage-stratified-cluster-rotating-panel` (matching `panel.household_continuity: rotating-panel` already in `sampling.yml`), or introduce a distinct `two-stage-stratified-cluster-panel-revisit` tag?
- **Panel sub-samples of an earlier wave (`Albania 2003/2004`, `Serbia and Montenegro 2003`, `Tanzania 2019-20`, `Malawi 2013-14`)**: Follow the `Uganda 2009-10` exemplar convention (keep `two-stage-stratified-cluster` and record the parent frame in `frame` + `panel.role`), or introduce a separate `panel-subsample` tag?

---
### Phase 3 — verification (fill at task end)
- `lsms_library/_sampling_structural_tags_audit.py` — `OK (anchored on §2, §3, §4)`: unimported read-only diagnostic module reusing `sampling_records`, `SamplingRecord.from_config`, `population_records`, `countries_root`, and `Country.waves`; zero `_BUILD_TRANSFORMS` closure coupling.
- `tests/test_gh1134_sampling_structural_design_tags.py` — `OK (anchored on §3, §4)`: pins live 38-country / 148-wave coverage counts, bidirectional freeze compliance, verbatim `CONTENTS.org` quote locators, Option B simulated admission/refusal, and zero cache-hash coupling with no hardcoded hex digests or skips.
