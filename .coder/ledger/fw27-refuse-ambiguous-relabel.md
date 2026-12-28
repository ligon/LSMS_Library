# Prior-art ledger — fw27 refuse ambiguous scalar `labels=` reversals unconditionally (GH #787)

## §1 Task

Implement maintainer ruling `(2)` on GH #787 (2026-12-27):

- Scalar `labels=X` (`Country._relabel_j`) operates on an already-harmonized `j` (or aliased `crop`) index level keyed by `Preferred Label`.
- When any *served* `j` value has more than one distinct non-blank/non-marker target in column `X` of `food_items` / `harmonize_food`, raise `LabelAmbiguousError` **unconditionally** (rather than only under `LSMS_LABELS_STRICT=1` and serving arbitrary last-row-wins with `LabelAmbiguousWarning`).
- Attach the structured ambiguity report (`labels`, `column`, `n_ambiguous`, `n_values`, `rows`, `row_share`, `n_table_ambiguous`, `ambiguous`) to `LabelAmbiguousError.report` so programmatic callers can still inspect the conflicting targets.
- Keep `LabelAmbiguousWarning`, `merge_label_ambiguity_reports`, and `feature._ATTRS_CARRIERS[9]` (`"labels_ambiguous"`) importable / intact for backward API and carrier-index stability.

## §2 Existing machinery

- `lsms_library/country.py`:
  - `Country._relabel_j` (`5895-6134`): post-hoc `j` / `crop` relabeling on `Preferred Label`.
  - `_audit_label_ambiguity` (`14278-14360`), `LabelAmbiguousError` (`14182`), `LabelAmbiguousWarning` (`14160`), `doc_parts` (`12794-12810`).
- `scripts/gen_data_method_docs.py` & `docs/guide/data-methods.md` (pinned by `tests/test_api_discoverability.py`).
- `docs/guide/label-selection.md`, `.claude/skills/add-feature/food-acquired/aggregate-labels/SKILL.md`, `AGENTS.md`, `lsms_library/countries/Niger/_/CONTENTS.org`.
- Existing tests: `tests/test_food_labels.py`, `tests/test_gh926_niger_curated_labels.py`, `tests/test_gh1964_relabel_sum.py`, `tests/test_feature_attrs_carriers.py`, `tests/test_gh1970_feature_audit_routing.py`, `tests/test_api_discoverability.py`.

## §3 Invariants & behavioral consequences

- **Well-defined forward coarsenings/projections are untouched:** `labels='Aggregate'` (on all 5 curated food countries and 4 asset countries), `labels='Demand'` (Nigeria), and any column where every *served* `Preferred Label` maps to at most one non-blank target continue to work identically. Unserved crosswalk conflicts (where a `Preferred Label` absent from `df` has multiple targets) remain silent (`_audit_label_ambiguity` inspects only served non-null `j` values).
- **One-to-many reversals on served labels now refuse immediately:** `Country('Niger').food_acquired(labels='Original')`, `Country('Mali').food_acquired(labels='Code')`, `Country('Nigeria').food_acquired(labels='2016Q1')`, or a broken bucket column with conflicting rows for a served `Preferred Label` (such as the pre-R16 Nigeria `Unground Ogbono` fixture) now raise `LabelAmbiguousError` regardless of `LSMS_LABELS_STRICT`, never fabricating last-row-wins raw spellings or summing over row-order choices.
- **Pass-through vs. ambiguity precedence:** When `LSMS_LABELS_STRICT=1` is set and a request has both unmatched and ambiguous served labels, `_audit_label_pass_through` still raises `LabelPassThroughError` first; when `LSMS_LABELS_STRICT` is unset, check ambiguity before emitting `LabelPassThroughWarning` so a call that refuses with `LabelAmbiguousError` does not emit a dead `result.attrs['labels_unmatched']` warning for a frame that is never returned.
- **Zero cache-hash movement:** `_relabel_j` and `_audit_label_ambiguity` sit strictly on the API read path outside all `@build_transform` closures (`0 / 603` country, `0 / 1,648` wave, `0 / 57` `@build_transform`, and `0 / 38` `framework_imports_fingerprint` hashes move against `dd106b34376313c8d9856302c752f017b5c80c5b`).
