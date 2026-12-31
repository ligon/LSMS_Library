# Tanzania Y5 village prices, aggregate verification (#2633, #2649)

Search tier used was ripgrep and Git. This follows the repository template,
STANDING.md and the earlier `2633-2649-tanzania-community-prices.md` (#2686).
The shared ledger skill was unavailable in this checkout.

## §1 Task

Check the support for #2633 and steps 1–3 of #2649 in the held 2020-21
release (catalog 5639, TZA_2020_NPS-R5_v02_M, per the wave's
`Documentation/SOURCE.org:5-8`). Compare membership with #2657. Keep
`community_prices`, its source fields and all valuation rules unchanged.

## §2 Existing machinery and callers

Library paths below are relative to `lsms_library`. Tanzania paths start
at `countries/Tanzania`. The only caller found for the private audit was
`tests/test_gh2633_2649_tanzania_held_audit.py`. The audit has no registered
build role. No table, mapping, diagnostic or producer needs a new option.

| Anchor | Existing behavior and coverage |
|---|---|
| `source_access.py:321-329,369-403`, `local_tools.py:get_dataframe` | Inventory and checksum-checked numeric projections. Read each form's item dictionary by code. |
| `_/tanzania.py:374,2347,2512`, `_/categorical_mapping.org` | Separate household and community mappings, native village division and interview links. See #840, #1091 and #2686 tests. |
| `_community_prices.py:26-31,80-191`, `diagnostics.py:652` | #2657's fourteen foods, exact links, complete geography and votes within variety then cluster. See `test_gh2632_community_prices.py`. |
| `crop_valuation.py:1855` | `_other_sellers` excludes the entire voter. Pass one median per voter and source item with denominator one. |
| `2020-21/_/food_acquired.py:20-92`, `_/tanzania_residence.py:64-82,144-175,345-350` | J1 and J1A Q3/Q4 fields and #2290's four-answer classification with competing prior-household claims. See `test_gh2290_tanzania_household_residence.py`. |

## §3 Definitions

Inherit STANDING.md §3, CLAUDE.md on cluster identity,
`data_info.yml:115,122,147,310,499,4478`, Tanzania
`_/data_scheme.yml:113,148,412,846-928` and
`_/CONTENTS.org` under #113, #840, #1045, #1091, #1972, #2290 and #2652.
Keep the community interview, source variety, preferred food and sampling
cluster distinct. The logical wave here is Y5 alone. The earlier four
rounds in one folder and the Extended panel are outside these comparisons.

## §4 Invariants

Inherit STANDING.md §4 and #2686 §§4–5. Keep keys, answers, alternative
rates, small cells and deletion experiments out of the reportable result.
Check all supplied country and wave metadata. Require unambiguous links
and one eligible purchase per household and food. Use each location's own
explicit mass. A sampling link establishes neither current residence nor
purchase location. Keep all eligible purchases in the main comparison.

## §5 Reuse decision

- Keep #2686's native-basis and Country/Feature checks. Use the existing
  linked diagnostic for overlap. Its comparison unit differs from #2633.
- For #2633 use the existing exclusion statistic separately by interview
  and by exactly linked cluster. Only the interview comparison includes
  region-only matches. Keep the two bill groups separate.
- For #2649 count singleton cluster-food cells before requiring either
  reference. Check both inclusive tenfold directions, distinguish any
  purchase support from three or more households, and use #2290 for
  residence sensitivities. Neither existing price screen does this.
  Use the two native mass codes only. The broader `KNOWN_METRIC` table
  (`transformations.py:1738`) includes volume. Keep exact fractions through
  the purchase median to preserve inclusive boundaries across units.

## §6 Open questions

The producer would need to verify the submitted units, amounts and bills.
The original rice transfer fit and prediction rules are still needed for
#2649 step 4. These comparisons cannot identify a true price.

## Phase 3 — verification

- OK (§§1–4) — `held_summary`, `_y5`, `_unique`, `_food_form` and
  `_markets` check the release, dictionaries, metadata, join keys and
  contributor identities. The held fixture admits only counts and booleans.
- OK (§§2–5) — `_quote` keeps the two location bases separate.
  `_kg_comparison` gives one vote per interview or exact cluster. An
  independent calculation matched both kg selections and the existing
  linked diagnostic.
- OK (§§3–5) — `_purchases`, `_joint` and `_dual_reference` matched
  independent household counts, medians and selections for each residence
  choice. The tests cover repeated buyers, mixed waves and exact boundaries.
- OK (§§1,4–6) — `summarize` and the Tanzania note preserve the limits
  of these checks. Country and singleton Feature matched every eligible
  village quote on its own native basis.
