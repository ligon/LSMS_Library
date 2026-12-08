# Prior-Art Ledger - #1710 preferred and aggregate asset labels

Inherits [STANDING.md](STANDING.md). Synthetic-plumbing candidate, based on
development `1123ff278a988a77447e02d8a1921cec8a3b6e23`. Search tier: Git +
ripgrep and a standard-library text census of the four pinned country
configurations. Runtime verification used only invented payloads and tracked
metadata in isolated roots.

## §1 Task, restated

The [2026-12-01 owner ruling](https://github.com/ligon/LSMS_Library/issues/1710#issuecomment-7323198308)
supersedes the warning-only treatment in [the first ledger](1710-asset-label-collisions.md)
and [#1891](https://github.com/ligon/LSMS_Library/pull/1891). In registered
`assets`, preferred `j` should combine only spelling/language variants of
one item, not different questionnaire items. The old coarse vocabulary is
explicitly selectable as `labels='Aggregate'`; `Value` alone is additive.
Verify both API axes and preserve the default payload and survey grain.
The first country rollout is Niger only, on plumbing pin `76b0a181d`. It uses
the four registered Niger Section 07/12 item cards and independent aggregate
co-report evidence. The metadata seals and release boundaries are recorded in
Niger's `_/CONTENTS.org`. No respondent record is an authoring input.

## §2 Existing machinery

| Source at the pin | Role and verification anchor |
|---|---|
| `lsms_library/country.py:3079,1050,952`, `CLAUDE.md:359-404` | Country reads the packaged table and row-unions the country override by source key. A country row replaces the whole inherited row, including a missing Aggregate cell. Wave/build lookup has different precedence and is not the new hook. Tests: `test_categorical_merge.py`, `test_categorical_mapping_resolution.py`. |
| `lsms_library/country.py:4744,4828,4890,5177`, `lsms_library/_build_registry.py:201` | Asset Preferred is post-read `harmonize_assets` keyed by raw label, after declared grain normalization. #1891 observes distinct-item aliases on the final returned key and warns with counts only. Tests: `test_harmonize_method_auto_dispatch.py`, `test_gh1710_asset_label_collision.py`. |
| `lsms_library/country.py:585,4544,4612,4714,9085` | Scalar and dict `{'j': ...}` feed the scalar selector from the generated registered accessor. That selector currently resolves FOOD tables, even when called from assets; the food aggregate branch sums ALL numeric columns. It cannot be enabled as-is for assets. Tests: `test_food_labels.py`, `test_label_selection.py`. |
| `lsms_library/country.py:10241`, `lsms_library/feature.py:1466,1490`, `lsms_library/errors.py:9` | Pass-through audit, strict-label mode, and Contract B for an unavailable label variant. Feature already carries `labels_unmatched` per kept country. Tests: `test_feature_attrs_carriers.py`, `test_food_labels.py`, `test_label_selection.py`. |
| `lsms_library/feature.py:718,724,783,883`, `lsms_library/country.py:11373` | Existing assets measure registry, strict numeric operands, duplicate collapse and most-complete-row retention. Canonical Feature alignment retains already-named keys and does not resolve the current preferred collision. Tests: `test_gh323_grain_contract.py`, `test_gh1710_asset_label_collision.py`, `test_feature_canonical_index.py`. |
| `lsms_library/currency.py:248,289`, `lsms_library/country.py:9084-9097` | Currency is attached per wave, as index or column, before scalar labels. Market and numeraire are applied afterward. Tests: `test_currency.py` (including Country/Feature currency cases). |

## §3 Definitions and conventions in force

- `lsms_library/data_info.yml:111` declares assets' `(t, i, j)` canonical
  grain, not a household total. See [STANDING.md](STANDING.md) §§3-4 and
  `CLAUDE.md` "Grain Collapse", plus the asset skill section "Target schema".
  **Only** `Value` is additive (`feature.py:718`), not `Quantity`,
  `Age`, `Purchase Price` or `Purchased Recently`.
- The current global vocabulary has 147 source keys. The four local deltas
  (Burkina Faso, Mali, Niger, Uganda) have 45/47/100/0 keys, giving
  192/194/238/147 effective keys. Only Niger overrides global keys (nine);
  the other two deltas add local keys, which also need Aggregate values.
  These are text counts, not evidence of observed survey labels or collisions.
  The source anchors are global `harmonize_assets.org:7`, Burkina Faso
  `_/categorical_mapping.org:918`, Mali `_/categorical_mapping.org:782` and Niger
  `_/categorical_mapping.org:1374`; Uganda has no table of this name in its configured tree.
- Coarsening is not limited to `Furniture` and `Truck/Van`: examples include
  `Tablette` vs `Ordinateur`, still vs video camera, and complete dining
  sets vs standalone chairs. Keep a true instrument-defined combined response
  as a combined response; do not infer which component the household owns.
  Matching capitalization or two translated strings is not evidence of
  equivalence for ambiguous categories.
- Country source boundaries: Burkina 2021-22 holds only the Panel assets
  member (the cross-section `s12` gap is explicit in
  `Burkina_Faso/_/CONTENTS.org:2537-2539`, not an absent household asset).
  Mali has EAC-I and EHCVM instruments (Mali `_/CONTENTS.org:6-10`);
  checked YAML assets declarations are EHCVM waves only, and 2021-22 raw IDs
  retain `EHCVM21_` unless on an approved panel link (ibid. 3653-3675).
  Niger's 2014-15 household key requires `EXTENSION` including split-offs
  (Niger `_/CONTENTS.org:479-499`); these earlier pre-label asset collisions
  were corrected there, not evidence of a current post-label bug.
  Uganda's eight-wave stock table uses `gsec14`, not the Section 15 durables
  expenditure flow (Uganda `_/CONTENTS.org:4193-4222`, TODO). Its compiler
  correction explicitly said the older code/output disagreement was
  historical, while 4,237 served post-label duplicate keys remained in
  that measurement (ibid. 2750-2776). The later fixed-STORAGE checkpoint
  explicitly did not remeasure that count (ibid. 5599-5624). No new native
  idiosyncrasy or conflict with those dated limitations was established.

## §4 Invariants and assumptions

- No default item loss, value change, or new reconciling reducer. Keep raw
  `i,t,j` and any extra valid coordinates, default order, payload and provenance
  except reviewed preferred label substitutions. Keep #1891's warning until
  uniqueness has been verified for every country in its scope.
- Match `docs/guide/label-selection.md:86,222` for missing-curation failure,
  distinction from malformed schema, unmatched-label disclosure and strict
  policy. A curated aggregate is a function of each served Preferred label,
  not of a raw code already discarded. Detect contradictory nonblank targets
  for one Preferred label rather than let arbitrary row order decide. Never
  accidentally sum an unmapped Preferred string into a coincidentally
  same-named aggregate bucket.
- Aggregate by the full key with `dropna=False` and `sum(min_count=1)`.
  Preserve currency metadata and never sum distinct currencies under one
  label. With currency as a column, preserve that option across the operation
  and refuse an ambiguous key if needed, not a row-choice or a sum.
- Read-only production caches: preserve storage; existing hash provenance rules
  stand. A shared Org edit affects all wave fingerprints that include the
  global Org directory, not just assets (`country.py:1790-1797`), and via
  wave hashes all dependent country-table hashes (`country.py:5282-5291`).
  Local Org edits conservatively affect the corresponding country tables.
  No claim on numeric census or on prewarming; no hash-gate change proposed.
- For Niger check within-wave injectivity across the whole owned item card,
  not merely pairs present in one old bucket. A same-code correspondence is
  not semantic authority across releases, and broad versus qualified card
  labels stay separate. Explicitly retain 2011-12's reported unlabelled
  `166` in Preferred, with the old target `Other`. Only within-wave
  identity and independently supported literal aliases are joined.

## §5 Reuse decision and bounded first candidate

1. Add targeted registered-accessor routing for `assets(labels='Aggregate')`,
   including the `'Aggregate Label'` alias and existing dict `{'j': ...}`
   shorthand. Keep other modes and derived food's path and signature
   unchanged. The asset-specific coarse path selects the effective read-time
   `harmonize_assets` table and validates its Preferred-to-Aggregate
   relation. It uses the existing parser, `LabelUnavailableError`,
   `_audit_label_pass_through`, and Feature forwarding, including the one
   missing-curation warning and attrs carriers. Preserve the existing
   default no-op and plain structural errors for malformed key/table.
   A served zero-row answer needs no curation or second read and projects
   its index, attrs, currency and typed zero-length `Value`. If a nonempty
   result lacks `Value`, distinguish a legitimate absence from a broken
   result via `Country._materialization_entry` and
   `_required_scheme_columns`. The former uses `LabelUnavailableError` and
   the latter a contextual plain `KeyError`. An actual column supplied by
   a bare Make producer is still valid.
2. In the explicitly requested aggregate view, project `Value` and necessary
   currency metadata, use the existing additive registry/numeric preparation
   and grouping semantics, and omit item-level fields explicitly in the
   docstring. Do not reuse the generic most-complete-row fallback to present
   one item's Age/Quantity as if it described the aggregate. Restore attrs.
   An all-NA Value group remains NA. Preserve a null key subject to existing
   strict read semantics. This is a post-read plumbing commit, expected
   zero hash moves subject to a measured base/candidate proof.
3. Make mapping curation a separate commit in the *same reviewed batch*.
   Keep the old coarse label for each curated source key as its Aggregate
   target; supply local override and singleton target values explicitly,
   and split the Preferred side by corroborated item identity. No generic
   change to additive inheritance or the hash contract. Until the maps are
   complete and independently reviewed, test the plumbing on synthetic maps
   but do not publish it as completion of #1710.
4. Extend the existing Niger `harmonize_assets` table with the pinned old
   country/global Preferred target in `Aggregate Label` for every owned card
   key. Reuse `Country.categorical_mapping` and `_aggregate_asset_labels`.
   No shared map, source configuration, household ID or reducer change. An
   out-of-card spelling is not a new witnessed item. Check that inherited
   rows and retained historical spellings do not make the effective reverse
   relation ambiguous. Check every reviewed native code pair, always with a
   separate check for the held 2011-12 miss in the header codebook.

Synthetic acceptance: real generated Country and Feature calls backed only
by invented pre-label frames; same household with Truck/Van and separate
furniture items, old default collision positive control; distinct default
keys with exact non-key payload/order; Aggregate Value matches independent
old-coarse regroup, with one all-NA and one actual zero group; no other
measures summed/sampled; two waves, two households and currency modes
`None/index/column`; no unintended pooling across keys; aliases, blank
target and unmatched/colliding strings, missing/malformed curation, single
Feature warning for missing countries and country-scoped attrs with the
good-country output intact. Keep existing food/label, aggregation/currency,
collision-warning and index tests green. Check the market/numeraire ordering
or explicitly report it untested.

Native acceptance (separate access plan): seek exact, owned, lawful
pre-finalize asset snapshots for every affected country/wave with SHA, cache
stage and base provenance, or producer-verified equivalents. Run base and
candidate separately against private immutable copies, compare multiplicity
by raw/Preferred/Aggregate key, default row and payload conservation, and
aggregate `Value` totals/missing masks per old coarse key with agreed
floating tolerance. Flag true alias categories co-reported by a household
rather than writing a silent reducer. Run metadata hashes in separate
processes and roots, record country/wave movement and wider exposure before
publishing. No claimed current-native equivalence from historical snapshots.

## §6 Open questions for the coordinator

- The coordinator authorized the documented Value-only aggregate view
  for this phase. No extension to another non-additive policy is implied.
- The coordinator chose a complete Niger country delta for the first rollout.
  The shared vocabulary, other warned countries, and original non-ISA cases
  are not adjudicated. Even local Org files have nonzero rebuild fanout.
- If actual same-item aliases coexist in a household after names are
  refined, or the instrument's identity is ambiguous, require evidence or a
  decision before changing grain or retiring the guard.
- Neither the plumbing candidate nor a country map test asserts the native
  served frame's row-level equivalence. Native access, independent review
  and publication/CI are separate steps.

## Phase 3 - verification of the plumbing candidate

- `Country._aggregate_asset_labels`: OK (§§2-5). Real generated Country and
  Feature calls using invented pre-finalize frames check row-level default
  conservation, old coarse Value totals, all-NA and zero separation,
  Aggregate aliases, unmatched metadata and strict behavior, refusal of
  missing/malformed/conflicting crosswalks, and preservation of the currency
  coordinate under both forms. Post-review cases check direct typed empty
  answers (with and without an incoming Value, across currency modes), the
  unchanged empty/preferred read, absent and optional Value with a single
  Feature warning, and the distinct required-column and bare Make outcomes.
  No independently implemented Feature fallback.
- `Country.__getattr__` finish: OK (§§2, 5). Asset Aggregate is dispatched
  separately from food and before the existing market/numeraire steps.
  Boundary spies pin call order and operands; they do not test live geographic
  inputs or currency factors. Existing uncurated default mappings and collision
  warning are unchanged.
- Source-free regression band: 233 passed, 11 warnings (24 cases under
  `tests/test_gh1710_asset_aggregate_labels.py`; no credentialed cases).
  `scripts/gen_data_method_docs.py --check` and `git diff --check` pass.
  Two earlier fixture assertions corrected nullable dtype and the pre-existing
  currency index that numeraire supplies to the market step.
- Metadata-only probe: 0 of 15 country/table, 0 of 78 wave/table and 0 of 3
  build-transform registry hashes moved, comparing base vs candidate across
  Burkina Faso, Mali, Niger, Uganda and GhanaLSS for assets, sample and
  food_acquired. Base package was projected from the pinned committed tree
  and both imports asserted exact source roots. This is a focused proof,
  not a corpus-wide or future mapping-edit claim.
- Runtime: `/local/job42516394/venv_img/bin/python`, `unshare -rn`, clean
  per-run roots, LSMS_SKIP_AUTH=1 and thread/build-worker counts at one,
  pytest `-n 2 --dist=loadfile -m 'not requires_s3'`. Job-local evidence:
  `isa-assets-review2.HWWf2b/{identity,focused-tests,docs-check}.log`,
  `isa-assets-review2-hash.vAMAyF/{hashes.json,summary.json}` and base/probe
  `isa-assets-hash.dvMrST/{base/hashes.json,hash-probe.py}` under
  `/local/job42516394/`. No shared cache write, provider access or CI.

## Phase 3 - Niger country curation verification

- `Niger/_/categorical_mapping.org` is OK (§§3-5). The pinned parent table
  and four exact-header/aggregate co-report receipts agree on every old
  target. Their union is exactly the 100 local raw labels, nine of which
  shadow shared rows. The other 138 effective rows preserve their inherited
  Preferred values and add no nonblank Aggregate targets. The runtime
  effective table has 238 unique original keys and all 100 filled edges
  induce one unambiguous Aggregate target per Preferred value (71).
- All 34/34/45/45 observed codes have distinct Preferred names within
  their own wave, including the 259 retained occurrences of unlabelled
  2011-12 code 166. The receipt has 18/18/16/20 co-reported distinct code
  pairs that once shared coarse labels, and the mapping separates all
  72. These constraints are over exact labels, not simulated harmonized
  data counts. The 4,484 old collision groups in the aggregate receipts
  are pre-candidate, not a fresh public API replay.
- The general machinery is reused (§§2, 4-5). The source-free all-card
  exercise supplied 474 invented rows to the public API using the actual
  country map and checked both Country and Feature against the prior
  coarse labels. Both default APIs preserved order, distinct item and
  household keys, and exact four-field payload values. Both Aggregate
  APIs retained exactly 342 old coarse keys and their independently
  grouped Value sums or missingness; neither included another payload
  field. The tracked regression additionally exercises currency modes
  `None/index/column`, wave subsets, EXTENSION-shaped keys, and the
  difference between all-NA, zero-plus-missing, and wholly hollow rows.
- Metadata-only comparison versus `76b0a181d` checks all 38 registered
  countries: 25 of 556 country-table and 100 of 2,323 wave-table hash
  slots changed, exclusively Niger (all 25 tables and 25 hash slots
  per wave). Shared build-transform fingerprints stayed equal (0 of 42)
  as did framework-import fingerprints (0 of 38). No acquisition or
  source bytes were consulted for metadata hashing. The Org map SHA-256
  was `b420fac7eabba79c5b2a64f858fef13ac7d7ab13d3b0cbb66c6e4b67260551ef`.
- The targeted source-free band, including the three tracked Niger cases,
  passed 297 tests with 1 skipped and 12 deselected (`-m 'not requires_s3'`).
  `make api-audit` passed with the mounted interpreter rather than a Poetry
  install. No framework, wave YAML, DVC, shared map or warning-policy file
  changed.
- Exact job-local artifacts under
  `/local/job42516394/isa-assets-niger-author.JzwyrQeP/` include
  `card-proof.py`, `card-proof.log`, `{base,map}-hashes.json`,
  `hash-summary.json`, `focused.log`, `targeted-regression.log` and
  `api-audit.log`. The cards and co-report SHA-256 identities are in Niger
  `_/CONTENTS.org`. The mounted venv ran in network-isolated private roots
  with exact import-path assertions and single BLAS/build workers. No native
  runtime access, publication, or CI is implied.
