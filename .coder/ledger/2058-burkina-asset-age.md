# Prior-art ledger for #2058 — Burkina Faso asset age

2026-12-16. Searched with ripgrep and git at ad9d5450c. Inherits
[STANDING](STANDING.md), [the source inventory](1983-input-inventory.md)
and [the Burkina Faso label review](1710-burkina-asset-labels.md).
Paths below are relative to `lsms_library/` or the repository root.

## §1 Task, restated

Map only numeric 9999 in Burkina Faso 2021–22 `assets.Age` to missing
when building the wave from Section 12. Keep source access lossless,
both components and every other reported field intact.

## §2 Existing machinery

| Location at base | Evidence and use |
| --- | --- |
| `countries/Burkina_Faso/2021-22/_/data_info.yml:325–346` | Both Section 12 files share `myvars`. The cross-section overrides only the household index with `cs_i`. Add focused coverage for the two files. |
| `country.py:2356` and `local_tools.py:2874` | `Wave.column_mapping` accepts an explicit dictionary. The one-column `df_data_grabber` branch calls `f.get(x, x)`. Test this path with real config and invented records. |
| `countries/Burkina_Faso/2021-22/_/mapping.py:400` | Roster `Age` handles date components. #321 also passes scalars through. Explicit asset mapping takes precedence over implicit name binding. |
| `source_access.py:261` | `WaveSources` supports native reads outside the transformation. Verify against both staged releases. |
| `country.py:2190,6137` | Wave and country hashes track wave YAML. See `tests/test_cache_hash_invalidation.py`. Verify both with private base caches. |
| `tests/test_gh1710_burkina_asset_labels.py` | Installed label and warm Country/Feature checks cover ordinary and grouped assets. |

## §3 Definitions and conventions

* `.claude/skills/add-feature/assets/SKILL.md:24` defines Age as “age of
  item in years”. Both 2021–22 releases ask years of possession at
  `s12q07`. Neither supplies a value label for the invalid duration.
* `countries/Burkina_Faso/_/data_scheme.yml:111–116` declares
  `(t, i, j)` and `Age: float`. The #1710 note in
  `countries/Burkina_Faso/_/CONTENTS.org:4621` specifies that an
  Aggregate request “returns only =Value= (and currency if requested)”.

## §4 Invariants and assumptions

The #1276 component split and #1244 household namespace remain in force.
The #2058 source counts are 14 panel and 12 cross-section ages. One
has neither 9,999 amount. Age treatment is independent of both prices.
Keep -1, zero, ordinary ages, existing nulls and unrelated codes. Keep
source files, other waves and the roster formatter unchanged. A wave
YAML edit moves cache hashes for tables using this wave's configuration.

## §5 Reuse decision

Extend just the 2021–22 assets declaration with the existing one-column
dictionary mechanism. No date parsing, guessing a missing reason,
numeric threshold, table hook, shared engine edit or schema bump.

## §6 Open questions

The meaning of the three -1 answers is unresolved. #2062 covers
amounts independently. Neither question blocks the exact age mapping.

### Phase 3 — verification

* OK (§§2–5). The explicit dictionary on `assets.Age` uses the shared
  fallback for every other value. The new two-component test failed
  on the original mapping and passed on the new one, including the
  pre-finalization wave parquet. Its 2018–19 control passed on both.
* OK (§§2–4). The `Age` formatter change is documentation only. The
  three -1 answers have positive quantities and positive amounts.
  None of the three is assigned a new meaning.
* OK (§§2–4). The new tests and #1710 Burkina Faso label tests passed
  together (15 tests). Native acceptance compares Wave, Country,
  Feature and Aggregate paths on fresh and previously warm caches.
