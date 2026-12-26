# GLSS1 and GLSS2 food bought or produced (GH #2471)

Grounded on cfea9c0ae with Git and ripgrep. GitNexus was unavailable.

## §1 Task

Allow either 1980s round to be built alone and keep Price required in the
GhanaLSS table. Close the documentation and test follow-ups from #2465.

## §2 Existing machinery

| Site in lsms_library | Purpose | Existing checks |
|---|---|---|
| countries/GhanaLSS/_/data_scheme.yml:71 and country.py:7711 | required Price and the script guard | test_gh2104_food_acquired_price_schema.py |
| countries/GhanaLSS/_/ghanalss.py:502 | derive_12b_fortnight_value | test_ghanalss_12b.py |
| countries/GhanaLSS/_/ghanalss.py:773 and _/glss_prices.py:109 | to_country_food_labels and price_item_table | test_ghanalss_food_label_canonical.py |
| countries/GhanaLSS/{1987-88,1988-89}/_/food_acquired.py | two money-only sections and one visit | test_ghanalss_visit_alignment.py |

## §3 Definitions

Inherit STANDING.md §§3–4, CLAUDE.md and lsms_library/data_info.yml.
GhanaLSS/_/CONTENTS.org under “12B is a value per eating occasion”
distinguishes recorded purchases since the last visit (12A) from a
fortnight equivalent derived for own production (12B). Both are money
amounts with u='Value'. Neither provides a unit price. See the food-acquired
skill and the country price names in 2393-ghana-food-names.md §4.

## §4 Invariants

Keep the single integer visit, expenditure, quantity, source, derivation
and household keys. A missing unit price must never become one. The
separate community price reports retain their descriptions and slots.

## §5 Reuse

Extend each output with an empty numeric Price at the existing assembly
point. Retain get_dataframe, to_parquet, visit and food-label logic. Check
a few decided names by item and Food status using the existing helper.
Vocabulary membership alone accepts another valid but incorrect name.

## §6 Open decisions

None required. This change takes no position on the 1998-99 tenure codes.
