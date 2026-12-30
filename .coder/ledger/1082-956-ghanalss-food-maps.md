# GhanaLSS food code lists and Aggregate labels (GH #1082, #956)

Search tier was git, ripgrep and Python. GitNexus was unavailable. This
ledger inherits STANDING.md and the repository's ledger template.

## §1 Task

Distinguish the two Section 12 FOODCD lists in GLSS1 and GLSS2. Check
what the seven wave food tables supply to the GhanaLSS food API and
compare their historical groups with the published country selection.
Keep every reported value, decoding, preferred name, group and grain.

## §2 Existing machinery

Paths below are relative to lsms_library or its countries/GhanaLSS folder.
Line numbers refer to 60ea6d443.

| Symbol | Location | Relevant checks and reuse |
|---|---|---|
| Named Org read and cascade | local_tools.py 3190, 3425, 3602, 3770 | First hit by name. Exercise both readers on both lists. |
| Level and wave overlay | local_tools.py 3272, 5833, 5927 and country.py 2814 | Repeated names can overwrite entries inside one file. Compare the parsed lists before making dictionaries. |
| Code to wave item | 1987-88 and 1988-89 _/food_acquired.py 58 and 86, _/ghanalss.py 563 | The scripts and derivation inputs use harmonize_food. See test_gh2471_ghanalss_lone_wave.py and test_ghanalss_12b.py. |
| Wave to country item | _/ghanalss.py 773 and 967, _/glss_prices.py 140 | Reuse to_country_food_labels and reconcile_after_crosswalk. TestVocabulary in test_ghanalss_food_label_canonical.py checks each wave axis and spelling drift on both label columns. |
| Country to group | country.py 4377, 5963 and 6154–6209 | Reuse Country._relabel_j. TestConfiguration in test_ghanalss_aggregate.py checks SkunkWorks/aggregation/ghanalss/selected_groups.yml. |
| Derived measures | transformations.py 5181, 5402 | Reuse the Country API and the existing derived methods. Do not change sums, price or recall. |

## §3 Definitions and conventions

- STANDING.md §3, CLAUDE.md “Categorical mappings” and “Derived Tables”,
  lsms_library/data_info.yml and GhanaLSS/_/data_scheme.yml.
- GhanaLSS/_/CONTENTS.org “12B is a value per eating occasion” and “One
  food vocabulary, not seven”. See also ghanalss-aggregate-recuration.md,
  2376-ghana-1998-food-codes.md and 2393-ghana-food-names.md.
- The food-acquired and aggregate-labels skills and docs/guide/label-selection.md
  govern the selection and refusal paths.

## §4 Invariants

STANDING.md §4 applies. The two module lists are distinct. Preserve the
raw column name and each list's text. Distinguish repeated labels from
duplicate code keys. Join a wave's Preferred Label to its own column in the
country table before checking the country Aggregate Label. A wave file edit
changes that wave's build hashes and dependent country hashes.

## §5 Reuse decisions

Use the existing categorical_mapping.org tables and both Org readers.
Test the two named lists and synthetic observations through the existing
builders. Use the published group selection as an independent check.
No survey transformation or general conflict policy is needed here.

## §6 Open decisions

Should the wave alternatives be kept as provenance or retired after review?
Until then retain them and the published country partition. A general
within-file conflict rule needs a separate framework decision. GH #1072
is advisory only. GH #1083 is a recall scope check.

### Phase 3 — verification

- `FOODCD_12A` and `FOODCD_12B` — OK (§2, §4). Both reader paths now
  return the same 61 and 52 rows respectively in each early wave. No
  tracked food consumer requests the old, ambiguous table name. The raw
  variable remains `FOODCD`. A direct metadata lookup must choose a section.
- `harmonize_food` — OK (§2, §4). The seven wave tables are unchanged.
  All 968 named rows join to one country row apiece and all 215 country
  names retain the selected 209 groups. The 409 differing historical
  targets include 22 blanks and remain review material.
- `CONTENTS.org` — OK (§3). Documented the two code lists, the header
  correction, the wave groups and the many-to-one sorghum crosswalk.
  The claim at `_/ghanalss.py:784–787` that distinct wave names cannot
  collide contradicts the reducer at line 967 and the GLSS3/4 tables.
- `tests/test_ghanalss_food_maps.py` — OK (§2, §5). Synthetic checks use
  the existing wave builders, reducer and Country methods. Separate
  synthetic replay of all 226 early module codes produced equal frames
  before and after. Held-source comparisons require the authorized reader.
