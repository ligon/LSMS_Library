# GH #2334 — Collection dates on community prices

**Search tier** — git history and ripgrep at `60ea6d4430` (no GitNexus
index). See also `fw27-currency-conversion-dates.md`, especially §6, and
`562-ghanalss-community-prices.md`. The development changes through
`907014bf6f` touched neither price builder nor the date declaration.

## §1 Task

Expose the price survey's Gregorian Year, Month and Day where supported in
GhanaLSS 1987-88, 1988-89 and 2012-13 and Ethiopia 2021-22. Use them for
automatic conversion through Country and Feature. The maintainer approved
“add dates and use them for conversion”. Keep every original reading and
leave undated rows on the existing fallback.

## §2 Existing machinery

Paths are relative to `lsms_library/`. Line numbers refer to the anchor.

| Existing code | Use and test |
|---|---|
| `countries/GhanaLSS/_/glss_prices.py:195–309` | `v_from_clust`, `assemble`, `melt_observations` and `build_glss12` preserve vendor observations. Only GLSS1 and GLSS2 use this last builder. `tests/test_ghanalss_community_prices.py` checks grain and native prices. |
| `countries/GhanaLSS/2012-13/_/community_prices.py:45` | `build` stacks foods and non-foods. The cover in section 0 was unused. Same test. |
| `countries/Ethiopia/_/ethiopia.py:5796` | `community_prices_for_wave` filters available foods and gives W5 its trimmed string EA key. Keep its five-wave scope unchanged. `tests/test_gh1287_ethiopia_community_declarations.py` tests the concatenator. |
| `calendars.py:172` | `ethiopian_to_gregorian` validates a complete Ethiopian date and returns its Gregorian equivalent. Tested in `tests/test_ethiopian_calendar.py`. |
| `data_info.yml:4440,5013`, `conversion.py:194–271,403–446,579–619` | Optional integer fields following `market_prices`, per-table row dates, source counts and backward factor lookup. `tests/test_gh2334_gh2197_conversion_dates.py` exercises Country, Feature, unmarked tables and undated rows. |
| `country.py:2475,6939` | `_input_hash` covers script literals and every Python file in the wave and country build directories. `_table_cache_hash` also covers the country scheme. Measure the change across all registered tables. |

## §3 Definitions and conventions

Inherit `STANDING.md` §§3–4, `CLAUDE.md` on data access and dates, and
`data_info.yml` on the public index and monetary columns. These are
reported integer components. No padded timestamp is served. GhanaLSS
`_/CONTENTS.org` under “Community price survey” quotes BID §6.2 on the
price interview, which “may not correspond to the date of the household
interview”. Ethiopia `_/CONTENTS.org` under “Community prices are a
different event” identifies W5 §10A Q4 as Ethiopian calendar.

## §4 Invariants

- Keep the survey cluster, item, unit and any vendor observation, including
  repeat visits. Join covers to the existing prices only through an
  unambiguous cluster key. Keep dates partial where supplied.
- GLSS6 has repeated covers and a year recorded as 3. Use only 2012 or
  2013 from unique covers. Never infer a date from a different cluster
  sharing the same market. W5 uses the numeric month code, even where
  the label resembles a Gregorian month name.
- Price is the only monetary field on these frames. Conversion uses the
  latest available rate at or before the query date. The shipped Ghana
  series jumps from 1988 to 1991, so 1989 readings retain the 1988 rate.

## §5 Reuse decisions

Extend the Ghana observation builder and the two wave scripts with their
survey-specific source bindings. Reuse `get_dataframe`, `to_parquet`, the
existing calendar converter, the optional integer convention of
`market_prices` and `Conversion Dates`. No change to the parser, household
date resolution, FX/PPP data, price aggregation, indices or registry of
derived quantities. Compare source counts and every target on both public
paths, with cold and warm checks.

## §6 Open questions

W4 has mixed year codes in its price cover. No calendar choice for W4 or
other waves is authorized here. Undated rows retain the existing fallback.

## Verification

The native index, original columns, dtypes and value fingerprints at
`0ac70e9c53` agree with `60ea6d4430` for 660,168 GhanaLSS prices, 45,257
Ethiopia prices and 705,425 pooled. Fresh Country instances read the
same frames without rewriting either cache. Counted from the underlying
price records and covers, the number of readings with a usable date by
component is as follows.

| Survey | Rows | Year | Month | Day | Amounts changed per target |
|---|---:|---:|---:|---:|---:|
| GhanaLSS 1987–88 | 16,582 | 16,582 | 16,454 | 0 | 11,936 |
| GhanaLSS 1988–89 | 12,642 | 12,642 | 12,642 | 0 | 0 |
| GhanaLSS 2012–13 | 288,243 | 281,730 | 281,622 | 281,622 | 224,993 |
| Ethiopia 2021–22 | 12,327 | 12,327 | 12,327 | 12,327 | 0 |

For GLSS1 and GLSS2, an independent unpivot matched all readings with
their interview months and years. GLSS6 has 6,513 prices without a
usable year. Of these, 1,676 have multiple matching covers, 4,640 a
missing year and 197 an invalid year. Of the 226,766 prices dated 2013,
1,773 are zero. Ethiopia W5 has 52 distinct collection days between
13 February and 2 June 2022. Independent offsets from 11 September
2021, the start of EC 2014, reproduced every W5 date.

On both Country and Feature, each of the six conversion targets matched
the independently selected annual factors. The changed amounts total
236,929 per target. Of 705,425 prices, 323,281 use the price interview,
13,994 the fieldwork midpoint, 368,150 the nominal year and none a
household interview. All readings without a price date retain their
original rates.

Compared with the anchor, 59 of 640 country hashes changed (GhanaLSS 22,
Ethiopia 37) and 191 of 2,767 wave cells (all seven GhanaLSS rounds via
the shared helper and only W5 in Ethiopia). All 60 build transform and
38 country import fingerprints stayed fixed. The price scripts' literal
source references include both new cover files with their DVC sidecars.

Cold requests for individual waves, warm requests and later reads from
an expanded cache gave the same prices and date counts for GLSS1, GLSS2,
GLSS6 and Ethiopia W4 and W5. W4 alone has no date columns and still
uses the midpoint for all 13,994 prices after W5 has been cached.
`tests/test_gh2334_community_price_dates.py` exercises the wave scripts
on small fixtures, daily rates, pooled reads and filtered GLSS6 counts.
