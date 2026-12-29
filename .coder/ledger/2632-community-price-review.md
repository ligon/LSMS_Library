# Prior-art ledger for community price review (#2632, #2652)

**Search tier** — git and ripgrep at `60ea6d443`. GitNexus and the shared
prior-art-ledger skill are unavailable. Followed the repository README,
template, STANDING.md, cross-country-features and Feature audit guide.

## §1 Task

Offer a read-only, opt-in diagnostic of Ethiopia section 10B kg readings
(2018-19, 2021-22) and a distinct review of matched stated-mass food
prices in Ethiopia 2021-22, Malawi 2019-20 and Tanzania 2020-21.
The maintainer approved preserving the reports. No valuation, correction,
ordinary warning, registration, script, label or cache-policy change.

## §2 Existing machinery

| Source in lsms_library | Reuse or boundary |
|---|---|
| `diagnostics.py:652,692` | Follow the opt-in inspection and deferred reader patterns. |
| `local_tools.py:2419,3425,4798`, `paths.py` | Read numeric answers through get_dataframe, look up local crosswalks, keep key spelling and the configured roots. |
| `countries/Ethiopia/_/ethiopia.py:5783,5796` | Strip prefixes and use harmonize_community_price. A food-only, deduplicated table cannot recover the complete #2632 sample. |
| `countries/Malawi/_/malawi.py:7653,7873` | CK source list, availability, EA prefix and numeric basis. No struck-cell imputation. See ledger 827-malawi-community-units. |
| `countries/Tanzania/_/tanzania.py:2355,2520` | Village bill and basis, native item variety and the existing cluster crosswalk. See ledgers 1091-tanzania-community-builder and 1045-tanzania-xwalk-community-clock. |
| `crop_valuation.py:1855` | _other_sellers excludes the voter and counts the other votes. Supply a single median per market with denominator one. See ledger 2015-sale-price-check-20261224. |
| `transformations.py:1738` | KNOWN_METRIC only for the named mass units. No inferred factor, size, volume or valuation ladder. |
| `quantity_audit.py:1625` | _stated_masses reads printed package masses for the separate Malawi purchase comparison. No inferred weights. |

## §3 Definitions

Inherit STANDING.md §3, CLAUDE.md on cluster identity and derived values,
`lsms_library/data_info.yml` (index_info, community_prices) and the
wave drivers. The schema's general “price of one unit” description needs
the country basis. Ethiopia serves a bill with Quantity, Malawi a bill
with NumberOfUnits and Tanzania a rate per native unit. See also
price-sources-comparison and 1909-market-cluster-grain.

## §4 Invariants

Inherit STANDING.md §4. Ethiopia CONTENTS.org “Cluster (PSU) identifier”
and “Community prices are a different event” constrain wave joins.
Malawi “v follows i” and “what Module CK actually asks” separate the
samples and leave unparseable counts missing. Tanzania #113 first calls
the link “infeasible without a lossy, unverifiable crosswalk”, then
documents the implemented cluster matches and regional fallbacks.
Keep cluster matches only. Preserve #840 variety and the interview key.
WAITING #114 covers earlier waves.

## §5 Reuse decision

Use existing readers, mappings, geography and exclusion arithmetic.
New work defines only the audited samples, the two different grains,
their thresholds and a review frame. The asset, quantity, sale and
valuation checks have different donors and rules. Raw kg comparisons
use all available products by source code. Linked comparisons use the
specified food lists, exact cluster matches with Region and Rural and
within-variety medians first. Household comparisons and #2633/#2634
overlap checks belong to the independent replay.

## §6 Decisions

A different basis is a hypothesis. Any served change requires separate
authority and evidence. The comparison supplies neither.

## Phase 3 — verification

- OK (§§1, 2) — `diagnostics.suspect_community_prices` imports its private
  module only on invocation. Unsupported pairs fail before any read.
- OK (§§2–4) — `_read`, `_ethiopia`, `_malawi`, `_tanzania` and
  `_readings` retain file and source keys, raw quantity text and bills.
  Tests cover both CK components, exact gates and the village price basis.
- OK (§§3–5) — `_linked`, `_compare` and `review` distinguish native
  markets from linked clusters. Synthetic checks cover duplicates,
  disjoint waves, other-market counts and inclusive boundaries.
  The private replay agrees on all five market comparisons and source
  keys. Holding the six Malawi high gram cells fixed, including explicitly
  sized purchases raises local medians from one to four and agreements
  with both references from one to two, reproducing #2652. Household
  purchases do not select market rows.
