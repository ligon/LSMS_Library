# Prior-Art Ledger — Burkina Faso price regions (GH #2597)

Search tier used was ripgrep and git. GitNexus was unavailable.

## §1 Task, restated

Align the 2021–22 Burkina_Faso market_prices Region index with the
corresponding cluster_features display labels. Keep all price slots.

## §2 Existing machinery

| Symbol | Path and line | Existing coverage | Decision |
|---|---|---|---|
| Region and strata | lsms_library/countries/Burkina_Faso/_/categorical_mapping.org:506–589 | GH #971 and tests/test_gh812_ehcvm_strata.py:148–156 | Extend both tables |
| Country._apply_categorical_mappings | lsms_library/country.py:5766,6417–6422 | Categorical resolver and mapping tests | Reuse the index and column path |
| market_prices | tests/test_gh2297_burkina_market_prices.py:223–310 | Source and public table checks | Reuse and test Region against the wave |
| Cache inputs | lsms_library/country.py:2521,6910,7057 | Country and wave fingerprint comparison | Reuse |

## §3 Definitions and conventions in force

See STANDING.md §3, lsms_library/data_info.yml:319 for price_obs,
Burkina_Faso/_/CONTENTS.org:3624 for the #812 Region × milieu ruling
and :3952 for the three price readings under #2297.

## §4 Invariants and assumptions

See STANDING.md §4. The form has no household or cluster assignment.
Only two of thirteen numeric codes agree between the covers and the
price file. Keep RegionCode, price_obs, Reading, Price and RecordedWeight
unchanged. Preserve the two milieu rows for every Region spelling.

## §5 Reuse decision

Extend the existing tables with three exact price labels and the six
corresponding strata variants. The price reader, #1060 province rule,
valuation code and public index stay in place.

## §6 Open questions for the human

None for these three spellings. The maintainer approved the existing
cover labels Boucle du Mouhoun, Centre-Sud and Plateau-Central. The
recorded weight interpretation remains as documented under #2297.

### Phase 3 — verification

- Region and strata — OK (§§2–5). On the isolated patch 52 tests passed
  across #812, #1060, #2297 and #2597. Price and cluster label overlap
  rose from 10 to 13 of 13. Of 642,810 slots, 147,153 changed label,
  including 85,521 of the 392,209 reported prices.
- Country and Feature — OK (§4). Before and after comparisons matched
  on 14 checks after applying the three substitutions to the reference,
  including sample, clusters, price rows and synthetic valuation controls.
- Cache inputs — OK (§2). All 34 country and 102 wave fingerprints on
  the tested development base changed with the country mapping file.
