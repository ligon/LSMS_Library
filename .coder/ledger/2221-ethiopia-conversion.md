# Prior-art ledger for #2221, Ethiopia 2021–22 conversion

**Search tier used** — ripgrep and git. Read the country record and the #2192,
#1055, #1056, #2197 and #2275 decisions. Follow `STANDING.md` §§3–4.

## §1 Task, restated

For automatic numeraire conversion, use the annual 2022 factor for Ethiopia
2021–22 household rows whose post-harvest date is recorded in 2014. Leave
`interview_date` and its diagnostics intact. This is the annual fieldwork
proxy approved on 27 December 2026. No particular interview day is inferred.

## §2 Existing machinery

| Symbol or record | Role | Prior checks |
| --- | --- | --- |
| `conversion._interview_dates` | Memoized logical wave selection, first dated visit, strict parsing | #1585 and #1045 |
| `conversion._query_dates` | Date or nominal wave fallback by row | `test_conversion.py` |
| `conversion._load_factors` | Original `Date` plus its resolved period start | `test_conversion.py` |
| `conversion.convert` | Shared division, warning, currency label and provenance for standalone and API calls | `test_conversion_interview_dates.py` and #1045 |
| `currency._all_monetary_columns` | Default monetary scope, separate from explicit wage columns | #2275 |
| `calendars.ethiopian_to_gregorian` | Calendar hypothesis only | #2192 |

## §3 Definitions and conventions in force

See `lsms_library/conversion/conversion_factors.org` for the date key and
denominators, `Ethiopia/_/CONTENTS.org` for #1038, #1056 and #2192, and
`docs/guide/feature.md` under Employee pay by job for explicit conversions.
The W5 date refers to a holder interview. The household cover omits the
requested date and the food questionnaire has no individual timestamp.

## §4 Invariants and assumptions

The ISO strings are present in the release. A full Ethiopian calendar
translation would place nine interviews before the same holders' first
visit and two in December 2021. The seven remaining possibilities do not
establish actual interview days. Keep dates, raw answers, warnings, strict
mode and the shared memo intact. Missing dates retain the wave fallback.
User-supplied date maps, including an empty map, control the conversion.
Country, wave and recorded year must match together. Other rows retain the
existing as-of behavior, including earlier rounds with suspect dates.

## §5 Reuse decision

Reuse `convert` and its shared factor table. Require the specific annual
2022 row for the affected observations, including in pooled frames. A
January date would permit future monthly or daily factors to substitute
for the annual one. Record the proxy and how many rows used it in conversion
metadata. No new date, value, currency, rate table or loader.

## §6 Open questions

Exact interview dates require other source evidence. The separate #2197
fallback policy for households without a date is outside this decision.

### Phase 3 — verification

The cold public food check covered 74,718 rows and 4,937 households. All
201 amounts for the 18 affected households now use the annual fieldwork
rate. The separate 3,465 households lacking a date still use 2021. The
original date table and warning counts survived warm and cold reads.

A separate replay of the original date map through `convert`, against
automatic FX and PPP-2017, found exactly 1,006 different amounts in ten
views. Some views cover the same transactions. Explicitly converting the
two labor columns also changes four earnings and one other payment. The
amounts outside the selected households, keys and nonmonetary fields
matched throughout. Pooled and single-country conversions agreed.

The conversion, date and Feature checks passed (197 passes and a cold
cache skip, then the warm date module passed). The final conversion and
date run passed 30 with the same skip, then all six date tests passed
warm. The API audit passed. No country or wave build hash changed.
