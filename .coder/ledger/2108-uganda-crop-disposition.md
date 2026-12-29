# GH #2108: Uganda in `crop_disposition`

Search tier: git + rg. Base e73e1dfe1. Standing definitions: `STANDING.md`; table contract:
`lsms_library/data_info.yml`, `SkunkWorks/crop_disposition.org`.

## 1. Task
Serve the uses on AGSEC5A / AGSEC5B (2009-10 to 2019-20) as `crop_disposition` rows on the harvest record
`crop_production` serves, without a changed `crop_production` value.

## 2. Reused
- `lsms_library/crop_disposition.py` (`UseAnswers`, `use_rows`, `assemble`, `native_units`), unedited: an edit
  re-warms Mali, Burkina Faso and Ethiopia.
- `uganda._production_observations` for the record identity. `_harvest_record_keys` and `_harvest_answers` were
  taken out of `crop_production_for_wave`, so both tables decode keys, units and the sale once.
- `restore_sale_value_2015_16`: the wave script's x100 correction (GH #829), moved so both tables share it.
- Names `percent_of` and `use_timing`, and the uses record's `also:` section, are PR #2377's (5ecdc4c39).

## 3. Decisions
| question | decision | by |
|---|---|---|
| unit of a use | the harvest record's, `harvest-record`; NA where it has none | maintainer 2026-12-21; NA: coordinator |
| records with no `crop_production` row (268) | served, `unknown_crop` for 36 | coordinator |
| 99999 in 2010-11 A seed | `Response` `coded`, no quantity | coordinator, on form p. 17 |
| losses above 100 | served as recorded, counted; no `Derivation` key | coordinator |
| value-only sales (50) | `blank`, `Value` kept | coordinator |
| `use_timing` of `given` | `realised-or-planned` where a manual says so, else NA | coordinator |
| 2019-20 Q12 in the sale's unit (37 records differ) | keep the harvest unit | coordinator |
| `valuation='sale_price'` for Uganda | kept, opt-in, Uganda named on the nine framework entries; for the maintainer to confirm, since the #2015 rulings did not name Uganda | coordinator |

Evidence for the unit and the price (n0128, step `ug-price2`): `Uganda/_/CONTENTS.org`, "crop_disposition".

## 4. Not done here
2005-06 AGSEC7 (household by crop); PART slots (GH #647); the undistributed 2018-19 A uses.
