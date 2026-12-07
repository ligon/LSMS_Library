# Prior-art ledger — #1045 Ethiopia ESS2 roster age and household interview dates

## §1 Task

Separate the existing Ethiopia 2013–14 `household_roster.Age` reference from source-supported `interview_date` candidates. Do not fold a change in reference time or currency-conversion behavior into a date-parser migration.

## §2 Existing machinery

- `Ethiopia/2013-14/_/mapping.py` converts complete Ethiopian birth components using `calendars` and passes the Gregorian birth date plus synthetic July 1, 2013 to `age_handler`. Reuse the century disambiguation, existing fallback order, and age agreement check. [PR #206](https://github.com/ligon/LSMS_Library/pull/206) deliberately introduced the synthetic reference and held the ambiguous W3 DOB aside.
- `datetime_parse.parse_datetime(calendar='ethiopian')` is the tested component converter and audit path. Use only complete triples for comparisons in this ledger. Do not treat ordinary partial-date imputation as source evidence for a missing interview date.
- `conversion._interview_dates` and `convert` use the first numbered available interview date by household and wave, with a nominal January 1 wave fallback. A new `interview_date` declaration affects more than the date table. Reuse the actual factor matcher for the exposure comparison below.
- See `STANDING.md` §§3–4, `lsms_library/data_info.yml` (nullable fractional `Age`), and Ethiopia `_/CONTENTS.org` (W2 native ID and cover ownership). Search used repository text and exact Git objects plus official producer documentation.

## §3 Source evidence

The study's household instrument was fielded in February–April 2014 as part of the third overall field visit, not July 2013. This numbering does not identify the third attempt on the household questionnaire. The cover dictionary records separate first, second and third interviews plus distinct enumerator and supervisor dates. The release declares the roster's 2-digit birth year and 13 Ethiopian birth months. The current public documentation is ESS2 v04. The checkout records v03. [Study fieldwork](https://microdata.worldbank.org/catalog/2247#data-collection) · [Household cover](https://microdata.worldbank.org/catalog/2247/data-dictionary/F69) · [Birth year](https://microdata.worldbank.org/catalog/2247/variable/F70/V2961?name=hh_s1q04g_3) · [Birth month](https://microdata.worldbank.org/catalog/2247/variable/F70/V2960?name=hh_s1q04g_2).

An aggregate-only census on the exact project-held v03 `sect_cover_hh_w2.dta` (5,262 nonblank, unique W2 household keys) found:

| Candidate | Nonmissing month | Complete as reported | Calendar-valid complete | Valid during Feb–Apr 2014 |
| --- | ---: | ---: | ---: | ---: |
| Household first interview `hh_saq13_*` | 5,259 | 5,254 | 5,253 | 5,096 |
| Household second interview `hh_saq17_*` | 1,313 | 1,313 | 1,313 | 1,284 |
| Household third interview `hh_saq21_*` | 136 | 136 | 136 | 134 |
| Enumerator `hh_saq26_{b,c,d}` | 5,227 | 5,227 | 5,226 | 5,129 |
| Supervisor `hh_saq27_{b,c,d}` | 5,142 | 5,142 | 5,142 | 5,050 |

The first date is the best-covered literal interview candidate, but it does not by itself identify when Section 1 was completed. A Section 1 missing/incomplete mark is nonblank in 114 first, 25 second, and three third interview rows, all with a valid date for that attempt. Do not treat an unmarked field as established completion or reorder the observed interview sequence by sorted dates. The second date predates the first in 48 of 1,312 valid pairs. Enumerator date differs from the first interview date in 2,035 of 5,217 valid pairs. The 157 calendar-valid first interviews outside the documented window are a distinct audit class, not a drop rule or evidence of a corrected value.

## §4 Material behavioral consequences

- Actual Wave, Country and singleton Feature on generated source rows retain the fractional public `Float64` age. Substituting only one generated February 2014 reference changed two DOB-dependent results (14.39 → 14 and 0 → 0.44) but none of five unaffected controls. The rounded-back result follows the existing reported-age agreement check. These are invented controls, not a proposed constant or a native effect estimate.
- With exact cover dates assigned to nonidentifying invented unit amounts, all six shipped conversion targets move on 5,253 lookup positions versus the nominal baseline when using every valid first date, or on 5,096 when using the documented window only. There are no newly missing factors in either scenario. These are factor comparisons, not a claim about any served expenditures, income, or monetary coverage.
- Keep W2 native `household_id2` and `individual_id2` for any later coverage or person linkage. No staff date substitutes, first valid appointment without a declared rule, age rounding changes, roster date joins or raw DOB output.

## §5 Reuse and sequencing

The literal first interview can be assessed as a new `interview_date` route independently of the age calculation. Before adding it publicly, decide whether to include the resulting per-household currency-factor switch or to keep the route out of automatic conversion until separately approved. Explain the audit treatment for partial and out-of-window date evidence using the shared parser. A roster-age change is separate. Establish attribution of the roster completion date or an explicit approximation and fallback, then measure age differences by source and agreement class using the proper keys.

## §6 Verification

Exact hosted code `881d9bb0d07ea0af1f80825422c20930fcfe8063`. Latest first-date and conversion counts repeat the same exact held cover object in a fresh local process. The object checksum and size match the Git pointer. No roster source, native birth values, raw dates or keys exported, and no new source fetched. Generated fixture used the exact Wave formatter and source-column declaration, plus private invented Sample values. No production symbols, values, cache keys or protected workflows were changed.

— Sue
