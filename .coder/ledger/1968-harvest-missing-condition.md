# GH #1968 harvest conversion with an unknown condition

Search used git and ripgrep at `41b106c9f`. This checkout has no GitNexus
index. Line references below refer to that commit. Inherits [STANDING](STANDING.md).

## §1 Task

Apply [the #1968 ruling](https://github.com/ligon/LSMS_Library/issues/1968#issuecomment-7680281259)
to the read-time survey median in `harvest_kg_factors`. Skip the
`unknown_condition` cell and use the unit pool. The subsequent maintainer
decision keeps the 250 kg ceiling in place while #1559 is considered
separately. Document the decision to leave Mali's 2017–18 share of area
left to harvest unread.

## §2 Existing machinery

| Source under `lsms_library/` | Operation | Tests under `tests/` |
|---|---|---|
| `transformations.py:4702,4807,4902` | Screen reported factors, mask missing units, then apply two support-gated medians | `test_crop_kg_factor.py` |
| `transformations.py:5476,5838,5928,5957,6475` | Resolve factors and report disagreements, then aggregate harvest and yield | `test_crop_kg_factor.py`, `test_crop_survey_kg.py` |
| `nigeria_harvest.py:293-295` | Pass the Nigerian frame and shipped table into those same transforms | `test_nigeria_safe_harvest.py` |
| `countries/Mali/2017-18/_/crop_production.py:15-25,81-109` | Decode 7F state, retain native answer, read kg per unit and stamp partial harvests | `test_gh1436_mali_eaci17_condition.py`, `test_gh1749_mali_kgfactor.py`, `test_gh1756_mali_partial_harvest_key.py` |

## §3 Definitions

See STANDING §3, `data_info.yml:1486-1494,1580-1601` and Mali
`_/CONTENTS.org` (2026-12-11, #1436). `unknown_condition` is “the sentinel
for a record whose condition code is missing or outside the source's labelled
scheme, or is a labelled answer a ruling declines to fold”. Mali's 12
`Egrener` answers remain recorded in `condition_native`. A `KgFactor` is
“Kilograms per ONE unit of this row's `u`”. `s7fq11` records remaining area
as a percentage. The existing key uses `s7fq10` and a recorded quantity.

## §4 Invariants

Inherit STANDING §4 and CLAUDE.md “Data Access” and “Pandas 3.0 Targets”.
Preserve the unit mask, the positive screened donor count, min_reports,
country and wave boundaries, and [Mali's 7F/11F partition](1754-mali-harvest-median-partition.md).
The survey median is also the reference for disagreement diagnostics on
reporting rows. Keep the same ranking, especially precedence of a valid
own factor. The canonical sentinel alone changes eligibility for the
condition-specific median. Keep raw NA grouping semantics intact.

## §5 Reuse decisions

Extend only `_survey_median_factors`. Use its existing unit-only fallback
for every row carrying the sentinel and retain all its eligible reports in
that pool. Reuse the public Country and transformation APIs to compare
cold results across the five countries declaring `KgFactor`, and
`local_tools.get_dataframe` to distinguish the raw area and finish answers
from served partial harvests. Add discriminating controls for both donor
and recipient behavior. Keep the survey readers unchanged.

## §6 Open questions

Metrological validation of the unit factors belongs to #1559. This change
implements the missing-state policy without selecting an alternative cap
or assigning a physical interpretation to an unidentified unit.

### Phase 3 verification

- `_survey_median_factors` — OK (§§2–5). Mask the sentinel's reports
  only in the fine pass. The original screened series supplies the unit
  pass. The new index and column cases in `test_crop_kg_factor.py` failed
  before this change and passed after it, including the support threshold,
  the refused report and the `shell_not_applicable` control.
- `harvest_kg_factors` and `harvest_kg` — OK (§§3–5). Updated docs and
  checked paired cold `Country(...).crop_production()` builds against
  `41b106c9f`. Independently grouped the screened reports in dictionaries,
  used `statistics.median` at five reports and reconstructed both the
  old and new per-row references and plot-crop sums. Inputs, source
  assignments, screened reports and harvest keys matched across builds.
- Mali `HARVEST_KG_2017_18` and the 7F regression — OK (§§1, 4).
  The 392 `Autre` and 136 `Charretée` fills add 1,082,023.12 kg to
  31,280,246.14 kg. The 131 shelled carts stay at 200 kg per unit.
  Another 406 references change on rows that retain their own reports.
  Median disagreements rise from 6,001 to 6,029 of 21,039. All other
  waves are unchanged. The 72 unfinished lines have the existing
  #1756 key, despite the issue body's “partial harvests carry no
  harvest-to-date key”. The area question stays unread (§3).
- Uganda `test_uganda_harvest_kg_baseline` — OK (§§4–5). In 2010–11,
  705 `Others specify` fills move from 8 to 20 kg (8 to 59 reports).
  Of these, 696 have quantity zero. The other nine add 3,012 kg
  across 251 units. No other wave changes harvests. The reference
  changes for 806 rows in 2010–11 and six in 2015–16. Disagreements rise
  from 40,965 to 40,987 of 89,237. The 403 unknown plots remain excluded.
- Other callers — OK (§§2, 5). All three Burkina Faso and five Nigeria
  waves retain the same factors, disagreement counts and harvests. Both GhanaLSS
  waves lack `u` and recorded `Quantity`. Both transforms consistently
  raise `ValueError` for the missing unit field.
