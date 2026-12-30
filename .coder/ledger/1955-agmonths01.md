# Prior-art ledger for #1955 items 1 and 2

**Search tier** Git and ripgrep per AGENTS.md §Code intelligence. Base
`60ea6d4430acec0672b92e2dcdf0c9ac17ee74ee`. The shared ledger skill was
unavailable. This file follows README.md, TEMPLATE.md and STANDING.md.

## §1 Task

Review completion months in Uganda UNPS 2015–16 and Niger ECVMA2 2014–15
`crop_production`. Establish the current behaviour, test the consequences of
candidate readings and leave the served data and calendar policy unchanged.

## §2 Existing machinery

Paths below start at `lsms_library/countries/` unless specified.

| Existing path | What to check | Prior tests or ledger |
|---|---|---|
| Uganda/_/uganda.py:3157,3224,3390,3599,3683,3723,4109 | Physical position before filtering, own visit and production id, end month mask and independent reported year | tests/test_gh2230_uganda_harvest_year.py, sweep-agw-uganda-20261221.md §2230 |
| Uganda/2015-16/_/crop_production.py:35–55 | Own rosters, value restoration, status and source fingerprints | tests/test_gh1987_uganda_2010_harvest_month.py provides the paired-map comparison pattern |
| Uganda/2015-16/_/interview_date.py:6–21 | GSEC1 civil date only | 1045-uganda-2015-16-internal-month.md, country notes #2231 |
| Niger/2014-15/_/crop_production.py:83–190 | Numeric and labelled reads, 6a month parser, single-line sale allocation and farm residual | tests/test_gh1045_niger_harvest_start*.py |
| Niger/_/niger.py:24,1350,1484–1606 | Household extension, nullable Float64 months, line support and sale input reconstruction | tests/test_gh1457_niger_multi_plot_sales.py, 1045-niger-harvest-start-month.md |
| lsms_library/datetime_parse.py:139–155,343,431 | Only 6a has a Niger crop MONTH receipt | tests/test_gh1045_niger_month_receipt_scope.py, 1045-niger-harvest-month-receipts.md |
| lsms_library/country.py:5017,6298 | Sample lookup, id walk, canonical text conversion and empty-row removal | tests/test_gh1204_uganda_crop_wave_coverage.py, 1535-crop-month-carriers.md |

## §3 Definitions in force

- STANDING.md §3 and `lsms_library/data_info.yml:3420–3473` govern start,
  end, carrier and reported year. See CLAUDE.md §§Dates, Missing-value codes.
- Uganda/_/CONTENTS.org §§1198, 2151, 2230, 2231 and the #829 WAITING
  entry distinguish visits from seasons and household contact from the
  agricultural event. Year 6f_1 stays as recorded. Start 6e is a comparator.
- Niger/_/CONTENTS.org §§679, 1360, 1457 and R6 at 4890–4940 record the
  full household key, single-line sales, start 00 and separate end 99.

## §4 Invariants

Follow STANDING.md §4 and CLAUDE.md §§Data Access, Grain Collapse. No
acquisition, in-tree data, cache clearing, API or framework edits. Keep the
visit, slot, row, sale, sample and panel links. Do not turn a visit reference
year into a reported year, the household cover into two interview dates,
or a 99 into a month. A 5A label alone cannot identify the 5B index.

## §5 Reuse decisions

Reuse the wave producer and own mappings, canonical carriers and line
selector. Compare conditional projections by full key using independent
eligibility, month and attachment checks. Keep simulated mappings outside
production. The later #2230 year ruling and R6 supersede any proposal to
replace the recorded year or rename 6a. New tests cover the two-visit
positional alignment and the end-only sale support boundary.

## §6 Decisions outstanding

Which date dictionary, if any, is authorized for each visit and which
unlabelled codes are admitted? For Niger should 6b supply whole months and
should an unfinished response be retained separately? May a completion
month by itself affect row retention or the location of a sale? Coordinate
new receipt ownership separately before enabling either change.

### Phase 3 — verification

- `_visit`, `_build`, `test_visit_local_months_keep_physical_line_and_reported_end_year`
  and `test_missing_visit_end_never_uses_start_or_other_visit` — OK (§§2–5).
  The existing producer preserves positions, keys, recorded year and all
  non-month cells across distinct invented dictionaries.
- `test_ecvma2_month_option_keeps_unfinished_distinct_from_blank` and
  `test_ecvma2_unfinished_warning_depends_on_where_99_is_separated` — OK
  (§§2–4, 6). The same missing month can imply different receipt and strict
  behaviour. No change to R6 or its registered sources.
- `test_ecvma2_end_only_can_change_single_line_sale_support_in_both_directions`
  — OK (§§2, 5–6). The existing selector demonstrates both boundaries.
- Country notes — OK (§§3–6). The earlier Uganda note's universal year
  agreement claim conflicts with its own visit-A count. Niger records
  the synthetic sale counterexamples without assuming their frequency.
- Six new cases passed in a 183-case data-free selection. Held-source
  measurements, survey interpretation and production approval remain
  separate. No producer or existing test changed.
