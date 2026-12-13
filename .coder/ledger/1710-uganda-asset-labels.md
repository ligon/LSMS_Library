# Prior-Art Ledger - Uganda #1710 Preferred and Aggregate assets

Inherits [STANDING.md](STANDING.md) and [the accepted selector ledger](1710-asset-aggregate.md).
Search tier: git + ripgrep at exact parent `38d7c9c8e`, plus the authenticated
count-and-questionnaire-card receipt. No native inputs are open for authoring.

## §1 Task, restated

Curate Uganda's registered stock `assets` item labels, retaining distinct
reported questionnaire items in Preferred and preserving their old coarse
targets only in explicit `labels='Aggregate'`. Leave the eight Wave scripts,
Country compiler, household walk, default Value, and inherited global
vocabulary in place. The native diagnosis measures direct pre-panel labels
only. A real public cold/warm acceptance is a separate lane.

## §2 Existing machinery

| Source at the pin | Role and targeted verification | Decision |
|---|---|---|
| `lsms_library/country.py:3079`, `lsms_library/categorical_mapping/harmonize_assets.org:7` | Country row-unions local overrides by literal source key. `test_categorical_merge.py`, `test_categorical_mapping_resolution.py`. | Reuse |
| `lsms_library/country.py:4744,4979` | The default maps literal source text to Preferred and preserves rows. Explicit Aggregate then maps Preferred to exactly one old bucket and groups Value with `sum(min_count=1)`. `test_gh1710_asset_aggregate_labels.py`, `test_gh1710_asset_label_collision.py`. | Reuse |
| `lsms_library/countries/Uganda/_/assets.py` and country Makefile | Stock compiler concatenates by wave without baking in cluster, applying its existing household walk once. `test_uganda_assets_script.py`, `test_no_v_join_declarative.py`. | Unchanged, rerun |
| `lsms_library/countries/Uganda/2005-06/_/assets.py` through `2019-20/_/assets.py` | Eight Wave leaves keep reported, owned and nonzero stock Value. Sealed eight-leaf native and synthetic receipts. | Unchanged |
| `lsms_library/country.py` Country/Wave cache hashes, `lsms_library/_build_registry.py`, `CLAUDE.md` cache notes | Country Org inputs contribute to country-local hashes. Measure exact affected keys rather than promise only assets rewarm. `test_cache_hash.py`, cache fingerprint checks. | Reuse |

## §3 Definitions and conventions in force

- The canonical schema specifies `assets: (t, i, j)`
  (`lsms_library/data_info.yml:111`). See `STANDING.md` §§3-4, the existing
  selector ledger §§3-5, and the assets additive registry in
  `lsms_library/feature.py`. `Value` only is additive. Retain masks and
  currency without giving a new meaning to Age, Quantity, or Purchase Price.
- In the pinned Uganda `_/CONTENTS.org:4193-4220`, GSEC12A/GSEC14 records
  estimated current owned-stock Value rather than the separate annual
  Section 15 Part D durables flow. The label card and Value filter are not an
  ownership-count estimator or consumption expenditure.
- The sealed eight-leaf census manifest
  `6f1357adf47169c1f003593e380d7c41d0164698032f71ebb945c7cbe4a8fafb`
  admits only hashed stock wave scripts and eight exact source pointers.
  It reports 116,808 retained stock rows, no incomplete/native duplicates,
  and 4,235 legacy alias groups *before* the household panel walk.
  `CONTENTS.org:2750-2770,5599-5635` records the earlier 4,237 as a different
  historical measurement, not an acceptance target or a same-stage comparison.
- A native code only has meaning within its own attached card. The first and
  last cards share 15 codes, none with identical attached label text.
  Later slots `Other 1 (specify)` and `Other 2 (specify)` remain distinct
  reported slots, without reading or guessing their free-text responses.
  First-wave numeric codes 113/114/115 have no attached label and must stay
  unchanged unless their own authoritative card supplies one.

## §4 Invariants and assumptions

- Preserve the Wave and VAR declarations/inputs, household walk, captured
  ordered non-item axes and payload, `id_converted`, and the no-Sample assets
  schema. No public builds with actual data, native reads, provider access,
  or global changes during authoring. See `STANDING.md` §4.
- The Uganda override must be injective within every sealed source card,
  including unobserved card items. Equivalent spelling forms must have the
  same prior aggregate target. The exact `Internet Access` lookup and the
  lowercase `Internet access` passthrough differ under the existing
  case-sensitive dictionary. Keep the lowercase legacy-unmatched spelling
  untouched, rather than assigning its unobserved late-wave case to the
  earlier old bucket. This does not assert two different questionnaire
  concepts or alter the installed selector. The other inherited unmatched
  literal, `Washing machine/Driers`, also has zero retained rows in both
  late cards and is left unchanged.
- Keep the old alias dictionary effective for the exact admitted rows in the
  Aggregate request. Keep truly unmapped names/codes pass-through, where
  sanctioned, and do not group unlike currencies or fill missing amounts.
  Any two raw spellings sharing one Preferred key must resolve to one old
  bucket, not rely on row order.
- Only the local Org map and the explanatory Uganda note should change in
  the package. Only Uganda's existing hashes may move. Keep the shared
  collision warning and mapping untouched.

## §5 Reuse decision

| Quantity | Decision | Reason |
|---|---|---|
| Distinct questionnaire labels | Extend the Uganda Org overlay only | Existing literal lookup separates native spellings, without a schema or leaf change. |
| Old buckets, missingness, currency, menu | Reuse existing explicit Aggregate path | The tested selector owns Value-only arithmetic and label diagnostics. |
| Compiler and Wave inputs | Reuse unchanged and replay with invented inputs | A separate historical compiler bug does not justify changing it for labels. |
| Native label-card provenance | Reuse seal and count-only metadata | No raw repeats, no public or newly observed key claim. |

## §6 Open questions for the human

- The panel-aware public comparison and the historical two-group difference
  remain untested here. They require an independent, separately inventoried
  review after this artifact is frozen.
- No stronger source label authority for numeric 113/114/115 is supplied.
  This does not block a local candidate that preserves them as-is.

## Phase 3 - verification

- **OK (§§2-4):** 62 exact raw keys carry their unchanged old coarse bucket
  in the new Uganda-only table; 85 other inherited rows retain their exact
  default mapping. Each of the eight full source cards remains injective
  under the literal lookup (22 x 6 and 28 x 2). Both late unmatched labels
  and 113/114/115 remain uncurated. No global mapping or warnings changed.
- **OK (§§2-5):** 146 guarded offline regressions passed, including all five
  Uganda card/public tests and the five pre-existing compiler tests.
  Paired actual warm Country and singleton Feature serve the exact non-item
  payload and order before/after; the independently regrouped legacy default
  totals equal the explicit Aggregate Value output. Comparisons cover no
  currency, currency column and currency index, plus real zero versus all
  missing and strict unrenamed behavior on invented inputs. In the compiler
  tests only, the existing walk sees an invented local crosswalk file.
  No claimed current Country, Feature, or post-walk output from native data.
- **OK (§§2,4):** Metadata fingerprint comparison from `38d7c9c8e` to
  product `1fbf7663d` moves 28 of 556 country-table hashes and 224 of
  2,323 wave-table hashes, all existing Uganda paths. Imported framework
  fingerprints 0/38 and transform fingerprints 0/42. No scope extrapolation.
  The read-only all-country traversal consults tracked crosswalk metadata and
  receives ENOENT for all attempted raw or in-tree parquet lookups. It
  opens no source binaries. The test lane makes no native binary attempts
  and uses no tracked panels.

### Serialized stock follow-up

- The rejected frozen `9e3e1465f` briefly preserved the typed-card distinction
  in its tests, but stock mixed-item storage writes the actual first-wave
  unknowns as `113.0`, `114.0`, and `115.0`. The inherited global table
  names all three `Other`. The separate 2005-06 hosted replay found 3,376
  old groups, of which 3,375 are the previously witnessed typed-card pairs
  and one is this serialized three-item group. Do not extrapolate those
  one-wave counts into the eight-Wave typed or historical served counts.
- **OK (§§2-5):** The narrowly extended Uganda table preserves those
  three exact stored strings in default Preferred and retains the old
  `Other` bucket only in explicit Value-only Aggregate. Unmatched bare
  strings and all other entries are unchanged. In particular the genuine
  later numbered Other response slots keep their names and prior bucket.
  The real warm API/Feature control is red on the prior map after the
  stock writer and green on the corrected map, with a decimal-only
  subset and a combined invented cross-wave case preserving Value,
  missing versus zero, and disjoint wave keys. No raw native acceptance
  is claimed by authors.
