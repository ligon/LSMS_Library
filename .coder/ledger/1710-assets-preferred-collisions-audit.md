# Prior-Art Ledger — GH #1710 Empirical Asset-Label Collision Census & Ruling E3 Split Design

Inherits [STANDING.md](STANDING.md), [1710-asset-aggregate.md](1710-asset-aggregate.md),
[1710-asset-label-collisions.md](1710-asset-label-collisions.md),
[1710-burkina-asset-labels.md](1710-burkina-asset-labels.md),
[1710-mali-preferred-assets.md](1710-mali-preferred-assets.md), and
[1710-uganda-asset-labels.md](1710-uganda-asset-labels.md).

Pinned base: `a7a1d18e50acb7244a581c735870822e5d8ee580` (`development`).
Search tier: Git + ripgrep + held-data census on sanctioned private L1 cache for
`Togo` (`2021-22`), `Benin` (`2018-19`, `2021-22`), `CotedIvoire` (`2018-19`, `2021-22`),
`Malawi` (`2004-05`–`2024-25`), and `Tanzania` (`2019-20`), plus static config and
global-vocabulary audit of `Ethiopia`, `Nigeria`, and all 25 countries declaring `assets`.

## §1 Task, restated

Execute the remaining diagnostic and design items of GH #1710 under maintainer ruling E3
(2026-12-01, "keep distinct `Preferred` items and make coarse groups opt-in via
`labels='Aggregate'` with `Value` as the sole additive measure") without editing any
existing runtime or country configuration file (`0` cache hashes moved):

1. **Item 1 (`Togo`, `Benin`, `CotedIvoire`)**: Measure every native item pair/group
   that currently collides onto the same `(t, i, j)` key after `Preferred Label` relabeling
   in `Country._finalize_result`, quantify exact colliding groups, affected/excess rows,
   and `Quantity`/`Value` consequences, and design/verify in memory complete country-local
   3-column `harmonize_assets` tables (`Original Label`, `Preferred Label`, `Aggregate Label`)
   bringing default `(t, i, j)` collisions to `0` while preserving exact `Aggregate` `Value`
   totals.
2. **Item 2 (ISA global-table inheritance)**: Measure duplicate `(t, i, j)` keys before
   and after global `harmonize_assets.org` relabeling on `Malawi` (all 6 waves) and
   `Tanzania` (`2019-20`, sole `assets` wave); statically audit `Ethiopia` and `Nigeria`
   asset declarations and schema against global `harmonize_assets.org`'s many-to-one
   coarse targets.
3. **Item 3 (`AssetLabelCollisionWarning`)**: Evaluate `_ASSET_LABEL_COLLISION_COUNTRIES`
   scope and retirement criteria across all 25 countries declaring `assets`.

## §2 Existing machinery

| Source | Role and verification anchor | Reuse decision |
|---|---|---|
| `lsms_library/country.py:1614-1648,6561-6579,6903-6911` | `_ASSET_LABEL_COLLISION_COUNTRIES`, `AssetLabelCollisionWarning`, `_asset_label_collision_counts`, read-time `harmonize_assets` rename in `_finalize_result`. | Reuse `_asset_label_collision_counts` and `_categorical_key_column` verbatim; leave `country.py` untouched (`0` hashes moved). |
| `lsms_library/country.py:6298-6380` | `Country._aggregate_asset_labels` — Value-only opt-in `labels='Aggregate'` path (`_ADDITIVE_MEASURE_COLUMNS['assets'] == ('Value',)`), `LabelUnavailableError` when `Aggregate Label` or `Value` is absent. | Reuse semantics in in-memory simulation and offline tests. |
| `lsms_library/categorical_mapping/harmonize_assets.org` | 147-row global asset mapping (50 distinct `Preferred Label` targets, no `Aggregate Label` column, 22 semantic many-to-one coarse targets). | Audit statically; leave untouched. |
| `lsms_library/countries/{Burkina_Faso,Mali,Niger,Uganda}/_/categorical_mapping.org` | Reviewed Ruling E3 `harmonize_assets` exemplars (PR #1924 / PR #1929). Mali's 47-row table is a strict superset of `Togo` (47), `Benin` (47), and `CotedIvoire` (45) with 100% agreement on prior `Preferred Label == Aggregate Label`. | Reuse exact reviewed English `Preferred Label` and `Aggregate Label` names for identical French EHCVM questionnaire labels. |
| `lsms_library/_build_registry.py` | `_BUILD_TRANSFORMS`, `_closure_parts`, `build_transforms_fingerprint`. | Verify zero closure coupling from new read-only audit module. |

## §3 Definitions, `CONTENTS.org` idiosyncrasies, and empirical evidence

- Canonical grain is `(t, i, j)` (`lsms_library/data_info.yml`); only `Value` is additive
  (`lsms_library/feature.py:_ADDITIVE_MEASURE_COLUMNS['assets'] == ('Value',)`).
- **Per-country `CONTENTS.org` idiosyncrasies reviewed first**:
  - `Togo/_/CONTENTS.org`: 2018 source modules live under `2018/Data1/` (`s12_me_tgo2018.dta`,
    full grid 277,695 rows) whereas 2021-22 lives under `2021-22/Data/` (`s12_me_tgo2021.dta`,
    owned-only 33,619 rows); red team F7 (L1758–1761) recorded 958 duplicated entries in 2021-22
    from read-time `harmonize_assets` relabeling; GH #1566/#2161 (L1465–1469, L1970–2010)
    note `s12q09 == 9,999` decoded as missing (1 cell) and off-grid fractional resale values,
    explicitly warning to keep native `s12q01` because `Tablette` and `Ordinateur` collide on
    `Computer`. Note: `Togo/2018/Data1/*` blobs are absent from the dispatch L1 subset, so
    Togo held-data census covers `2021-22` only while the proposed 47-row split covers both waves.
  - `Benin/_/CONTENTS.org`: 2021-22 `s12` is a full grid (361,440 rows, 40,335 owned) where
    2018-19 held answered lines (L944); red team F7 (L1392–1395) recorded 1,871 duplicated
    entries in 2021-22; GH #2062 (L1730–1733, L1795–1810) decodes `9,999` in 2021-22 `s12q08`
    (65 lines) and `s12q09` (23 lines, 18 in both) as NA while warning that post-relabel
    duplicate keys can multiply joins.
  - `CotedIvoire/_/CONTENTS.org`: 1985–89 CILSS waves declare no `assets` (L233); 2018-19 uses
    nested `Data/Menage/s12_me_CIV2018.dta` with uppercase `CIV`; red team F7 (L2092–2095)
    recorded 2,088 duplicated entries in 2021-22; GH #1566 (L1893–1904) notes 3,066/74,058
    off-grid integer `s12q09` values with no curated 9,999 decode.
  - `Malawi/_/CONTENTS.org`: 2016-17 and 2019-20 cross-section `assets` use wave-prefixed
    `cs_i` (`cs-17-`, `cs-19-`) household IDs (L4992–5001, L7939–7950); 2024-25 `assets.py`
    enforces IHS6 ownership over the 815 shared refreshment interviews (L10323–10360); GH #2161
    decodes `999,999`/`9,999,999`/`9,999`/`999` on Module L amounts and `m04a == 99` in 2004-05
    (L10507–10545).
  - `Tanzania/_/CONTENTS.org`: `2019-20` (`HH_SEC_M.dta`, SDD panel) is the sole wave declaring
    `assets`; live `WAITING #114` (L2316–2425) documents `2008-15` UPD `r_hhid`/`UPHI`
    back-casting and fan-out, and `2014-15` splits Refresh vs Extended cohorts.

- **Empirical Item 1 results (held data, pre-relabel `raw.is_unique == True` on every wave)**:
  - `Togo` (`2021-22`, 33,619 rows, 43/45 items owned; `Guitare` & `Piano...` have 0 owned rows):
    `784` colliding `(t, i, j)` groups, `1,742` affected rows, `958` excess rows across 7 buckets
    (`Furniture` 498, `Cooker` 144, `DVD/CD Player` 65, `Iron` 47, `Computer` 20, `Appliances` 9,
    `Camera` 1); `110,470,243` FCFA in colliding groups (`43,431,000` FCFA / `1,259` units would
    be dropped under naive `first()`).
  - `Benin` (`2018-19` + `2021-22`, 38,191 + 40,335 = 78,526 rows):
    `1,459` + `1,464` = `2,923` colliding groups, `3,320` + `3,335` = `6,655` affected rows,
    `1,861` + `1,871` = `3,732` excess rows across 8 buckets (`2018-19`) / 7 buckets (`2021-22`);
    `222,636,150` + `240,286,580` FCFA in colliding groups (`83,003,850` + `84,359,300` FCFA
    and `2,356` + `2,875` units would be dropped under `groupby().first()`).
  - `CotedIvoire` (`2018-19` + `2021-22`, 66,857 + 76,880 = 143,737 rows):
    `1,742` + `1,653` = `3,395` colliding groups, `3,911` + `3,741` = `7,652` affected rows,
    `2,169` + `2,088` = `4,257` excess rows across 8 buckets (`2018-19`) / 9 buckets (`2021-22`);
    `217,073,340` + `257,606,594` FCFA in colliding groups (`85,912,650` + `86,957,637` FCFA
    and `2,407` + `3,155` units would be dropped under `groupby().first()`).
  - Cross-wave card check: `Benin` 2018-19 vs 2021-22 differs on codes 25 & 30
    (`Climatiseurs/splits` vs `Climatiseurs/Splits amovibles`; `Bicyclette` vs
    `Bicyclette, vélo de course`), matching `Mali` and `Togo` (47 union labels). `CotedIvoire`
    uses identical 45-code cards in both waves (`0` diffs).
  - In-memory simulation of the proposed 47/47/45 tables reduces collisions to **`0`** across
    every wave (`index.is_unique == True`), preserves all payload columns identically, and
    reproduces exact legacy coarse `Value` sums (`max_abs_diff == 0.0`) under `labels='Aggregate'`.

- **Empirical Item 2 results**:
  - `Malawi` (6 waves, `2004-05`–`2024-25`, 422,826 rows): `0` pre-relabel duplicates, **`0`
    post-relabel collisions**. Global `harmonize_assets.org` matches 6/19 (`2004-05`), 8/32..36
    (`2010-11`, `2016-17`, `2019-20`, `2024-25`), and 0/32 (`2013-14`, ALL-CAPS), all 1-to-1.
    Counterfactual case-folding yields 8/19 and 11/32..36 hits and still `0` within-wave collisions.
  - `Tanzania` (`2019-20`, 61,725 rows, 1,182 households): `0` pre-relabel duplicates, **`0`
    post-relabel collisions**. All 53 `HH_SEC_M` labels are ALL-CAPS (`0/53` exact matches);
    counterfactual case-folding hits `7/53` and still yields `0` within-wave collisions.
  - `Ethiopia` (static config audit): 5 waves (`2011-12`–`2021-22`, `sect10_hh_w1..3` /
    `sect11_hh_w4..5`), no local `harmonize_assets` table (inherits global only), and declares
    **only `Quantity`** (no `Value` column), so `labels='Aggregate'` is structurally unavailable
    (`LabelUnavailableError`) under Ruling E3.
  - `Nigeria` (static config audit): 4 waves (`2010-11`–`2018-19`, `sect5_plantingw1..4` + W1/W2
    per-unit detail rosters), no local `harmonize_assets` table (inherits global only). Pre-relabel
    per-unit `item_number`/`item_seq` duplicates in W1/W2 collapse before `harmonize_assets`
    (`Value` summed, unit #1 `Age` kept). Both `Ethiopia` and `Nigeria` remain exposed in
    principle to the 22 semantic many-to-one coarse targets in global `harmonize_assets.org`
    (notably `Truck/Van`, `Appliances`, `Other`, `Furniture`, `DVD/CD Player`, `Electronics`,
    `TV`, `Musical Instrument`) whenever a wave's `.dta` value labels match two raw keys in one
    bucket.

- **Item 3 (`AssetLabelCollisionWarning`) evaluation**:
  - Across all 25 countries declaring `assets`, `_ASSET_LABEL_COLLISION_COUNTRIES` currently
    monitors only the 4 countries that *already* landed Ruling E3 splits (`Burkina_Faso`, `Mali`,
    `Niger`, `Uganda`), while all 5 remaining EHCVM countries with active local many-to-one
    collisions (`Togo`, `Benin`, `CotedIvoire`, `Senegal`, `Guinea-Bissau`) are outside the
    warning set.
  - Recommended policy: widen the guard to all `assets` countries (O(1) fast path when
    `index.is_unique` holds) rather than retiring it now; retire (or promote to `LSMS_GRAIN_STRICT`
    error) only after all 5 remaining EHCVM countries land E3 splits, all 16 global-only `assets`
    countries are empirically verified at `0` collisions, and CI enforces within-wave injectivity
    on every `harmonize_assets` table.

## §4 Invariants and assumptions

- Read-only diagnostic work: zero edits to existing `lsms_library/` runtime modules, country
  `categorical_mapping.org`, or `CONTENTS.org`; zero cache-hash movement across all countries.
- No real household IDs or environment-specific paths in tracked files.
- `Togo/2018` (`Data1/`) is unexecuted in held-data checks due to L1 scope omission and is
  explicitly documented rather than inferred.

## §5 Reuse decision

- Add unimported diagnostic module `lsms_library/_assets_preferred_collisions_audit.py` and
  paired offline + held-data regression test `tests/test_gh1710_assets_preferred_collisions.py`.
- Stage proposed `CONTENTS.org` notes and copy-ready `harmonize_assets` Org tables for `Togo`,
  `Benin`, and `CotedIvoire` in evidence (`contents_addition.org`) for conflict-free follow-up
  landing.

## §6 Open questions & Phase 3 verification

- `Togo/2018` (`2018/Data1/s12_me_tgo2018.dta`) should be verified on a node holding `Data1/`
  blobs before landing `Togo`'s `categorical_mapping.org` PR.
- `Senegal` and `Guinea-Bissau` (the other two unfixed EHCVM countries) and held-data verification
  of `Ethiopia`/`Nigeria` remain follow-up work for full #1710 closure.
- Verification results (offline + held-data pytest, AST / `_BUILD_TRANSFORMS` closure check,
  zero-hash-movement check, and `scripts/api_surface_audit.py --strict`) are recorded in the
  companion diagnostic report.
