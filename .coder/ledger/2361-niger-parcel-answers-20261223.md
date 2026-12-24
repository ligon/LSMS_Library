# Prior-Art Ledger -- Niger ECVMA parcel answers (#2361, #2362, #2363; findings for #2364)

> Inherits `STANDING.md` §0, `CLAUDE.md`, `lsms_library/data_info.yml`. Base: GitHub
> development `74a1a3f92`. Search: ripgrep (GitNexus not available).

## Task
Optional `plot_features` columns for Niger 2011-12 and 2014-15: first-visit use and area
worked, access and not-measured reason, three parcel amounts, and the second visit's roster.
#2364 (maintainer rulings of 2026-12-23): GPS = 1 in 2011-12 is missing; ten named parcels
take the second visit's figure in `Area`; `AreaCheck` flags 14 others.

## Reused
| symbol | use |
|---|---|
| `niger.plot_features_for_ecvma` (#2187) | untouched; the new columns are joined to its frame |
| `niger._ecvma_map` / `_ecvma_codes` | code -> word, raises on an unlisted code |
| `missing_codes.yml` tier B (#1983, #2161) | decodes at the read |
| `get_dataframe(missing_codes=False)` | WHICH code a cell held; no value comes from it |
| `monetary: true` in `data_info.yml` | currency label and conversion of the three amounts |

## New
`niger.ecvma_parcel_answers`, `ECVMA_ANSWER_CODES`, `ECVMA_PARCEL_COLUMNS`;
`niger.ecvma_area_rulings` with its pinned parcels, which raise if a figure changes.
The status map and the decision list are two statements of one fact, so the build raises
where they disagree.

## Decisions taken here (for review)
- Status columns beside values, rather than words in the value column.
- A second-visit figure is served on a unique key only; no table for the second-visit-only
  parcels (140 in 2014-15, 1 in 2011-12).
- Rents and pledges stay in one column, as the question asks them; tenure separates them.
- Site Q does not screen the new columns.
