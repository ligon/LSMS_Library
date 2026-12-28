# Prior-art ledger for #2297, Burkina Faso 2021–22 market prices

Search tier used was ripgrep and git history at `5d46293a5`. GitNexus was
unavailable. See also [the standing baseline](STANDING.md) and the
[original market_prices ledger](2297-market-prices-mali.md).

## §1 Task, restated

Expose all three reading slots on each of the 214,270 forms in the held
6277 cross-section. Preserve original place, period, item, unit and reading
information even when the price is blank. Keep the reported weight and the
uncertainty about its unit visible. Leave the 2018–19 community questionnaire
and the household surveys unchanged.

## §2 Existing machinery

Paths refer to `lsms_library/` unless qualified. The upstream sweep found
one existing provider, Mali, and no other market price adapter. Consumers
include Country and direct Wave calls, Feature discovery and assembly,
the quantity audit, currency conversion and the no-v-join registry.

| Symbol or convention | Source | Reuse and test |
|---|---|---|
| `market_price_observations` | `countries/Mali/2021-22/_/mapping.py:578` | Reuse its release-qualified row convention. Tested by `tests/test_gh2297_market_prices.py`. |
| `map_index` and absence of a cluster | `local_tools.py:5432`, `data_info.yml:299` | The existing `price_obs` marker preserves `j`. See the Mali tests and `tests/test_no_v_join_declarative.py`. |
| `get_data_file`, `get_dataframe`, `_read_stata_columns` | `data_access.py:3497`, `local_tools.py:2648,2897` | Reuse library transport. The fallback can project in Stata but the primary decoder selects after reading. See `tests/test_data_access.py` and `tests/test_gh2030_stata_columns.py`. |
| `read_module_d_columns`, `apply_on_read` | `countries/Malawi/_/malawi.py:1714`, `missing_codes.py:1225` | Precedent for a restricted decoder and missing-code hook. See `tests/test_missing_codes.py`. |
| `source_fingerprint`, `scan_script_data_refs`, `to_parquet`, `Wave._input_hash` | `local_tools.py:4021,4042,4554`, `country.py:2437` | Reuse the writer and hash the literal source path. See `tests/test_gh1288_niger_livestock_source_literal.py` and `tests/test_gh1742_burkina_leaf_pins.py`. |
| `get_categorical_mapping`, `harmonize_food`, `u` and `ehcvm_units` | `local_tools.py:3424`, `countries/Burkina_Faso/_/categorical_mapping.org`, `categorical_mapping/ehcvm_units.org` | Named Org tables, tested in `tests/test_categorical_mapping_resolution.py` and `tests/test_burkina_faso_food_labels.py`. |
| `_harmonize_country_frame`, `_check_no_all_null_columns` | `feature.py:1099`, `diagnostics.py:337` | All-missing optional columns drop before Feature concatenation. Check both Burkina-only and pooled reads. |
| `_monetary_columns`, `convert`, Site Q | `currency.py:192`, `conversion.py:172`, `quantity_audit.py:671` | Keep `Price` as the only money and screened column. See Mali's conversion and audit tests. |

## §3 Definitions and conventions in force

- `data_info.yml:60–63,299–307` gives `(t, Region, Rural, j, u, price_obs)`.
  Each slot appends `/slot:<n>` to `row:<source-fingerprint>:<ordinal>`.
  The ordinal is zero-based. Missing units use `transformations.U_UNKNOWN`.
- `data_info.yml`, Columns → market_prices → Quantity states “A measured
  weight in a different unit is not this column.”
- `countries/Burkina_Faso/2021-22/Documentation/SOURCE.org` assigns
  `Cross_Section` to 6277 v01. The §2026-12-22 country note states
  “Whether the two files are identical is not checked, because 6224's is
  not held.” Use that cross-section and no panel substitute.
- [The 6277 dictionary](https://microdata.worldbank.org/catalog/6277/data-dictionary/F51?file_name=ehcvm_prix_bfa2021)
  identifies the 27 allowed fields. Access only these fields and the selected
  categorical labels. No names of people or market names are needed.

## §4 Invariants and assumptions

- Keep all 642,810 slots. There are 392,209 supplied prices, including one
  zero, 199,351 weights with no price and 51,250 slots with only a flag.
  The flag is a separate answer. Of the affirmative flags, 22,827 lack a price.
- On the 27 approved fields there are 8,077 copies after the first. Among
  the 9,935 repeated combinations of the 18 non-slot fields, 5,195 have
  different prices in at least one slot. Neither count licenses a collapse.
- No source assignment to a household, `v`, guessed province or inferred
  week. There are six collection periods, including two fortnights.
- The 129,662 records with a market and period lack unit labels and codes.
  The other 84,608 have units, lack a market and period, and give a weight
  of 1 in all three slots even though only slot 1 ever has a price.
- The community manual pp. 150–151 refers to Q5.03–06. It does not establish
  the unit or scale of Q111a. Never infer a physical conversion or treat
  an unpriced weight as evidence of a purchase.
- Country should retain optional `Quantity` as missing. Feature drops an
  all-null optional field during preparation and restores missing values
  if another country supplies it. Keep the global requirement on `Price`.

## §5 Reuse decision

Use one new Burkina Faso wave script. The Mali hook reads twelve columns
twice and expects one observed price per row. Here a strict projection at
source and three slots per form are both necessary. Under the #2297 privacy
decision, resolve through `get_data_file`, verify the sidecar and project
directly in the decoder. The normal `get_dataframe(columns=...)` route
cannot guarantee this (§2). No change to shared readers, leaf pins or Make.
Reuse the existing country food and unit label tables, adding separate
named tables for market-only aliases. Keep original labels and codes.
Reuse the global monetary and quantity screening behavior. The calendar
year of collection is available separately from the wave year.

## §6 Decisions

The 27 December 2026 decision was “Yes, retain all three slots and mark the
uncertainty”. Use named categorical mappings following the add-feature and
food unit skills. Preserve unmatched labels. A conversion would need a
producer definition of the weights by series and reading.

Of 77 food product codes, 31 match the same code on the household card
after food label harmonization. Another 36 match labels under different
codes. The ten remaining product labels have entries in `market_price_food`.
For `Mil`, the price description and variety each specify petit mil.
The household label and variety for code 4 indicate imported rice, but
the description includes local rice. Retain both descriptions.

The seven `market_price_units` pairs agree with the country unit table and
the EHCVM card. The four other labels that share 147 with `unite` have
distinct meanings. Keep them verbatim. Do not apply the market-only
aliases to household data or overwrite the native price-form labels.

### Phase 3 — verification

`tests/test_gh2297_burkina_market_prices.py` checks the projection, sidecar,
identity, all 27 fields, capitalization and aliases, duplicates, blank
prices, the reported zero and the distinction between flags and prices.
All 37 market tests for Burkina Faso and Mali passed on the held releases.
All three examples in `docs/guide/market-prices.md` ran with the held data.
Pooling retains 642,810 missing quantities for Burkina Faso and 175,352
reported quantities for Mali. Conversion by collection year covers 59,037
reported prices in 2021 and 333,172 in 2022.

Both the default and Make backends built all slots from empty caches.
A second process read the default build, including wave subsets, without
rewriting either cache. Unsupported waves returned no rows. Changing the
source digest on a temporary copy changed the release identifier and both
cache hashes. Of 601 existing country and 2,578 wave hashes, only Burkina
Faso's 29 and 87 respectively changed, as expected for its country scheme
and Org file. No shared build or framework digest changed.
