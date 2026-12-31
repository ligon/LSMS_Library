# Prior-art ledger for #794 and #926 — EHCVM food spellings and legacy unit readers

Inherits [STANDING.md](STANDING.md). Search used git and ripgrep as in
`AGENTS.md` § Code intelligence. Against `479078593`, only the companion test imports
the private audit module. No production caller of its helpers was found.

## §1 Question

Which historic spellings still participate in a lookup? Separate the
configured pairs, a projection of labels from a given source, a screen of
current Country output and synthetic reverse lookups. None compares two
served builds. For #926 distinguish an Org text occurrence from a key
actually read. Keep all readers, dictionaries and their order intact.

## §2 Existing machinery and callers

Paths below are relative to `lsms_library/` unless noted.

| Boundary | Reuse and controls |
|---|---|
| Food product | `country.py` → `Wave.column_mapping` binds the file, column and explicit `harmonize_food` Original → Preferred dictionary. `local_tools.df_data_grabber` looks up the untrimmed value **before** `format_id`. A later `df_edit` hook cannot repair a lost match. See `tests/test_gh794_burkina_format118_keys.py`. |
| Source | `local_tools.get_dataframe` supplies category metadata and projected columns. `_redecode_cp1252` has file and format guards. A Latin-1 → UTF-8 round trip tests one signature only. Senegal 2018–19 S07B is documented as format 115, Burkina 2018–19 as 118. |
| Unit | Wave transforms precede the merged Country `u` lookup. `ehcvm.served_unit_labels` uses the real mapper. `carry_unit_size` composes sizes. See Benin 2021–22's explicit overrides, Togo 2018's numeric `ehcvm_units` and `tests/test_issue2163_senegal_paquet.py`. |
| Other consumers | `ehcvm.food_acquired_ehcvm`, `unit_match` and `nsu_product_crosswalk` handle acquisition sources, purchases and weights. Benin and Senegal 2018–19 `_/mapping.py::_s05_base` read household categories by code. Burkina's `_price_base` has a separate fallback. Harvest and seed lookups also use the shared dictionary. See `tests/test_gh1226_*community_prices.py` and `tests/test_ehcvm_unit_weights.py`. |
| Reverse | `Country._relabel_j` and `_audit_label_ambiguity` in `country.py`, `tests/test_gh926_niger_curated_labels.py` and `tests/test_gh2654_isa_food_aggregate.py`. Under #787 a served ambiguous scalar reversal raises `LabelAmbiguousError` with ordered targets in `report`. Strict pass-through can fail first. |
| Standalone Org | `local_tools.df_from_orgfile` and `all_dfs_from_orgfile` with typed defaults. GhanaSPS's three wave food scripts and `_/ghanasps.py` read `units.org`. Senegal's old script reads `unitlabels` outside the YAML path. See `tests/test_gh926_named_packaged_org.py` and `tests/test_ghanasps_crop_production.py`. |

## §3 Definitions in force

Use `STANDING.md` §3, `CLAUDE.md` §§ Categorical mappings and Derived Tables,
`lsms_library/data_info.yml` and the food-acquired, units and aggregate-labels
skills. The historical six-country 278,777 is a lower bound for the
`Ã` or `Â` predicate. Mixed loss, the lost ligature, reversible strings,
HTML entities and C1 controls can overlap. A signature match merits review.
A label can reach its Preferred spelling by pass-through even after a miss.

## §4 Invariants

- Follow `STANDING.md` §4. Distinguish unused category labels, unmatched
  values and nulls. Do not project a consumption mask onto the canonical
  acquisition rows or infer a source spelling from a many-to-one target.
- Keep Burkina R35(a), Niger's keys and the #787 refusal contract. An
  Aggregate column or `food_label_supplement` (#2749) is outside the raw
  Original → Preferred lookup. Do not use column position to select a key.
- See each country's `_/CONTENTS.org` for the Benin Piment hold, Senegal
  size and purchase treatment, Togo's Data1 release and deferred weights,
  Burkina's 2014 repairs and GhanaSPS's shared harvest vocabulary.
- Tests and diagnostics only. Country calls can populate private caches.
  Source inspection suggests no build dependency on this module or the
  country notes. No before/after fingerprint measurement is implied.

## §5 Reuse decision

Extend the #794 frozen-pair guard to Benin, Senegal and Togo. Use the
configured lookups and Country's own reversal on synthetic inputs. Add
only the missing signature, match and projection accounting. Keep changing
corpus counts in review evidence. Preserve explicit legacy codecs.

## §6 Limits on a future change

Before considering a migration, replay reader-only, crosswalk-only and
paired changes at each actual boundary on the appropriate releases. Compare
exact hits, source codes, sized units, purchase eligibility, acquisition
keys including `s`, reductions, values, nulls, dtypes, attrs and warnings
cold and warm. Include S05 slots, description, variety and fallback, active
NSU edges, tiers and factors, crop and seed consumers and Original conflict
reports. Neither a different display nor
a general transcode is authorized by these diagnostics.

## §7 Data1 check

The 2018 Togo product and unit projection covers all 112,087 rows. The
unit card has 15 entries and covers only part of the observed codes.
The added test checks both the labelled and numeric cases. This corrects
the country note and leaves the #1557 rule and the shared codebook intact.
