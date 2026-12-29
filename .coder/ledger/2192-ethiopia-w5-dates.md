# Prior-Art Ledger — GH #2192: Ethiopia 2021-22 (ESS5 / ESPS-5) interview dates and the food recall period

> Per-task ledger (from `TEMPLATE.md`). Research only, 2026-12-20, branch
> `sweep/ethiopia-2192-20261220` from `04325397a`. No served value changes; the
> only tracked edits are this file and a dated entry in
> `lsms_library/countries/Ethiopia/_/CONTENTS.org`.

**Search tier used:** ripgrep+git floor. The gitnexus MCP server failed to
connect in this session; call sites were found with `rg` and `git log -S`.

## §1 Task, restated

Ethiopia's wave `2021-22` declares `interview_date` (country `data_scheme.yml:115`,
canonical index `(t, v, i, visit)` in `lsms_library/data_info.yml:108`). The
wave reads it from the post-harvest (PH) **holder** cover
(`Ethiopia/2021-22/_/data_info.yml:226`, `sect_cover_ph_w5.dta`
`InterviewDate`, window 2022-03-01..2022-07-31), so it dates 1,475 households,
all rural (GH #1038/#1055). GH #2192 asks a narrower question: on what dates were
the **Section 6A seven-day food questions** asked, to the day, month or an
interval, so that a user can match ESS5 households to weather and prices? The
work is an inventory of all 68 released files, a reading of the questionnaire,
manual and BID, and a separation of four events: household interview, food
module, holder visit and market price visit. It also measures coverage and
checks the public record. Nothing is wired. Per the brief, uncertain bounds stay
out of `interview_date`.

## §2 Existing machinery (this task's area)

| symbol / record | path:line | what it does | tested? | reuse / extend / new |
|---|---|---|---|---|
| W5 `interview_date` | `lsms_library/countries/Ethiopia/2021-22/_/data_info.yml:226` | PH-cover `InterviewDate`, `calendar: gregorian`, sentinel `##N/A##`, window 2022-03-01..07-31 | GH #1045 parser tests | unchanged |
| `parse_datetime` / `DatetimeParseWarning` | `lsms_library/datetime_parse.py` (CLAUDE.md "Dates") | build-time date parse and per-wave report | yes | not touched |
| `conversion._interview_dates` | `lsms_library/conversion.py:97` | `{(i, t): Timestamp}` from `interview_date()`; `_query_dates` (`conversion.py:158`) uses it as the as-of date for `numeraire=` / `convert()`, else 1 January of the first year in the wave label | yes | **consumer to flag**: factors are annual. Served W5 `food_expenditures` (4,937 households, measured at `04325397a`): 1,454 at the 2022 factor, 18 at the 2014 factor (their out-of-window PH dates; converted values 2.6x FX, 3.5x PPP-2017), 3,465 at the 2021-01-01 fallback (GH #2197) (§6 Q2) |
| `ethiopian_to_gregorian` | `lsms_library/calendars.py:161` | EC to Gregorian conversion | tested, but (per the PR #2198 review) `tests/test_ethiopian_calendar.py` pinned the wrong dates until GH #2204 | **wrong in EC years divisible by 4 before GH #2204**: measured one day early on all 360 days of EC 1-12/2008, and on 1 Meskerem of 2000, 2004, 2012 and 2016; right on all 360 of EC 2014. The review traced it to `calendars.py:111` (`year % 4 == 0` where the docstring says `year % 4 == 3`). The one-day error itself sat in the leap-day count, `(year - 1) // 4` at the then-current `calendars.py:137`, which agreed with that predicate: changing the predicate alone moves no date. Not fixed here; GH #2204 fixed both. The first pass used it for every EC field. Since the review, the ESS3 calibration (EC 2008) and the W5 birth-date and mover brackets (births in EC 2008 and 2012, departures in EC 2012) are recomputed with an own converter (§G, §H). The W5 price, loan and event-month counts do not depend on it (EC 2013-2014, or counted by month) |
| CONTENTS: W5 interview-date section | `Ethiopia/_/CONTENTS.org:3647-3822` (GH #1038, #1055 addendum at ~3712-3734) | what W5 dates; the 30/38-file scan; "the PH-cover date dates the visit" | docs | **qualified** by the new entry (below) |
| CONTENTS: ESS1-3 Section 5 flags | `CONTENTS.org`, heading "2026-12-18 -- ESS1-3 household cover: the Section 5 ..." (GH #2141) | "do not read a contact date as the date of the food questions" | docs | same rule, now for W5 |
| CONTENTS: v03 release | `CONTENTS.org:1153` (GH #1127) | W5 holds `v03_M` | docs | cited |
| CONTENTS: W5 documents held | `CONTENTS.org`, headings "2026-11-09 -- W5 documentation holding ..." through "2026-11-10 -- Own W5 manual ..." (GH #650/#1570) | BID 78630, HH 78626, PP 78627, PH 78628, community 78629, manual 78631, report 78643, DDI PDF | docs | the documents themselves were text-extracted and searched for this task |
| Ledgers | `.coder/ledger/1127-ethiopia-w5-v03.md`, `650-ethiopia-w5-public-questionnaires.md`, `650-ethiopia-w5-remaining-public-documents.md` | release and document holdings | docs | cited |

## §3 Definitions & conventions in force

- `interview_date`: canonical columns at `lsms_library/data_info.yml:1217` (`Int_t` a single interview datetime, or per-`visit` start/end), index `(t, v, i, visit)` at `data_info.yml:108`. `data_info.yml:631` describes the table as "what the round's household cover records". W5 does not follow that rule. Its date comes from the holder cover, because the household cover releases none (CONTENTS.org:3735-3745).
- 7-day reference period: "The 7 days prior to the interview. If the interview is done on a Wednesday, the last 7 days are the days since the previous Wednesday." (manual 78631 §3.17, PDF p. 17, printed p. 16).
- Ethiopian calendar: EC year 2014 runs from 11 September 2021 to 10 September 2022. Megabit 1 is 10 March, Miazia 1 is 9 April, Ginbot 1 is 9 May and Sene 1 is 8 June 2022 (`calendars.ethiopian_to_gregorian`, which is right for EC 2014; see §2 for EC years divisible by 4).
- Own converter (`w3cal2.py`, `w5_recal.py`): Calendrical Calculations' Ethiopic epoch R.D. 2796, fixed day = 2795 + 365(y-1) + floor(y/4) + 30(m-1) + d. Checked against 1 Meskerem = 12 Sep 2007 / 2015 for EC 2000 / 2008 and 11 Sep 2021 / 2022 for EC 2014 / 2015, and Pagume 6 of a leap year (y mod 4 = 3) running into 1 Meskerem.
- "Visit" in the BID: an ESS round ("first visit ... September 2021 and January 2022", "second visit, between April and June 2022"), not a day. See §E.

## §4 Invariants & assumptions

- No served value changes, and no bound goes into `interview_date` (brief rule).
- `CONTENTS.org` is excluded from every cache hash (CLAUDE.md, "build-time `*.org` inputs ... `CONTENTS.org` excluded as docs"). This ledger is outside the package. The change is docs-only: no build or hash probe was run, and none is needed.
- PH cover is HOLDER grain: 1,596 rows, 1,581 households (CONTENTS.org:3740-3741).
- A shared visit or enumeration area alone does not establish the day. This is the brief's rule, and every inference below keeps to it.
- CONTENTS.org (#1055 addendum, lines 3724-3726) reads: "So W5's PH-cover date dates the *visit* at which the household questionnaire was administered (same-day is not documented and cannot be checked ...)". This task's evidence (§E, §G, §H) shows that the "visit" is the April-June round and that the food module came later than most PH dates. The statement is hedged and survives literally, but it must not be read as dating 6A. The new entry says so; the old text is left as it was.

## §5 Reuse decision

| quantity | decision | reason |
|---|---|---|
| W5 food-recall date | **none served** | not released (§B, §C) |
| documented food-interview interval | recorded in CONTENTS prose only | brief forbids wiring; maintainer question §6 Q1 |
| EC to Gregorian for price dates and loans (EC 2013-2014) | reuse `calendars.ethiopian_to_gregorian` | analysis only; right for those years |
| EC to Gregorian for ESS3 contact dates (EC 2008) and the W5 birth-date and mover brackets | own converter (§3) | the library function was one day early in EC years divisible by 4 before GH #2204 |

## §6 Open questions for the human

1. **Record the documentary bound machine-readably?** One documentary bound covers all 4,959 households: 6A asked after mid-May to 30 June 2022, recall about 8 May to 30 June. The rural data agree with it in direction only; for urban households it rests on BID §7 alone (Q6). The cautious bound is the whole visit: 6A April-June 2022, recall from about 25 March. It could go into a separate per-wave record, never into `interview_date` (for example beside `sampling.yml`'s `panel:` records or `recall`). This blocks closing #2192 as "documented" or "served".
2. **W5 money conversion dates.** A monetary W5 table requested with `numeraire=` (or passed to `conversion.convert`) uses an annual factor, looked up as of the household's served `interview_date` where one exists (`conversion._query_dates`, `conversion.py:158`), else 1 January of the first year in the wave label, i.e. 2021-01-01. Measured on served W5 `food_expenditures` at `04325397a` (`served_fx.py`; the same counts as the PR #2198 review): 4,937 households. 1,454 get the 2022 factor (FX 51.756, PPP-2017 22.124), which is also the factor the documented 6A window would give, because the factors are annual. 18 get the 2014 factor (FX 19.586, PPP-2017 6.349) from their out-of-window 2014 PH dates, so their converted values are 2.6 times (FX) and 3.5 times (PPP-2017) the 2022 ones; they are 9 households in EA `030512088800206` (Amhara) and 9 in EA `130103088800103` (Harar). 3,465 fall back to 2021-01-01 (FX 43.734, PPP-2017 16.524: converted values 1.18 and 1.34 times the 2022 ones). From the raw files the split is 1,474 dated and 3,485 not, of 4,959; 22 household-cover households (2 dated) are not in served `food_expenditures`, and served `food_acquired` has 4,941 (1,473 dated). The fallback is GH #2197 (open). The 18 are a separate case: their dates are served as recorded under GH #1055's ruling ("option (a), keep and document") and GH #1056's ("keep serving the 33 dates as recorded, counted and warned"). Should conversion treat an out-of-window date as no date? No change was made.
3. **Acquire `v04_M`?** The catalog serves `ETH_2021_ESPS-W5_v04_M` ("Version 04 (November 2026). Dataset updates.", Stata zip 78632, produced 2026-11-24; first recorded in our `SOURCE.org` on 2026-12-12). Its dictionary has the same 68 files and no household-cover date variable. Whether its data redact less is unknown: the v04 data were not downloaded.
4. **Ask WB / ESS for the household-cover Q20, or the 6A contact date?** The questionnaire collects Q20, but the release omits the variable entirely, not just its values. A data request is the only route to a household-level date.
5. **Qualify the #1055 sentence in CONTENTS.org:3724-3726 in place?** This task appended rather than edited (§4).
6. **Urban sequence.** BID §4.2 gives urban households "a single visit"; only BID §7 puts the consumption module after mid-May, with no rural/urban distinction. The urban data point the same way as §7 without confirming mid-May (§G, §H): Orthodox-headed urban households report meat in 6A at 51.2% (n=1,376), against 48.4% (n=810) in ESS3 towns before Lent and 14.0% (n=157) in Lent; urban departures are 27 in Megabit, 5 in Miazia and 1 in Ginbot; unpaid urban loans' expected repayment months jump at Miazia (2, 28, 45 for Megabit, Miazia, Ginbot). Urban loans stop at Ginbot (104, 54, 0), but under the twelve-month caveat of §H that is weak evidence. So urban 6A probably came after Section 1, and the CONTENTS entry keeps the one documentary window, saying that for urban households it rests on BID §7 alone and giving the whole visit (6A April-June 2022, recall from about 25 March) as the cautious bound. Is that the bound the library should state for urban households?
7. **Serve a released exact date that is not the 6A date?** Two such dates exist (§M): the livestock-cover `InterviewDate` (first-round visit) and the community price date `cs10q04a/b/c`. Neither dates the food recall. Serving either is a schema decision, and this task stopped at the write-up.

---

## A. Release held vs catalog

- Held: `#+CATALOG_IDNO: ETH_2021_ESPS-W5_v03_M` (`Ethiopia/2021-22/Documentation/SOURCE.org`). The record also carries `#+CATALOG_LATEST_IDNO: ETH_2021_ESPS-W5_v04_M` and `#+CATALOG_LATEST_SEEN: 2026-12-12`, and no DOI line.
- Fetched 2026-12-20 into a private data root through `get_data_file`: 68 `.dta` and 8 documents, **76 of 76 md5 equal their sidecars** (`$SUE_OUT/fetch_inventory.json`).
- Catalog (API `https://microdata.worldbank.org/index.php/api/catalog/ETH_2021_ESPS-W5_v04_M`, `/data_files`, `/variables?page=1..26`): version notes "V02 financial services added; V03 plot geovariables replaced; V04 Dataset updates" (DDI prod_date 2026-11-24). It lists **the same 68 file names**, with identical case counts on all 68 and identical variable counts on 66. The two differences come from one dictionary misfiling: `s3q34_a` "34a. Day of birth in Ethiopian calendar" carries the odd vid `F4_V191` and sits under `sect_cover_pp_w5` (30 vars) rather than `sect3_hh_w5` (68). Our v03 files have it in `sect3_hh_w5` (69) and `sect_cover_pp_w5` (29). **No catalog data file is missing from our holding.**
- Related materials: 11 resources. All documents are held except the tax-module report 98963 (`ESPS_TAX_report_2024_webfile.pdf`, downloaded to scratch and searched for this task, §J). The three v04 microdata zips (78632-78634) are not held.
- Catalog collection dates: PP and livestock 2021-09-16..2022-01-31; crop cut 2021-10-01..2022-01-31; PH 2022-04-01..2022-06-30; household and community 2022-04-01..2022-06-30.

## B. Inventory: all 68 released files

The 30/38 split in CONTENTS.org:3730-3734 is a class list, not a file list: "the community sections, `sect12*-15*_hh`, `sect3b/5*/6b*/6c/7*_hh`, `cons_agg`, `food_cf`, two livestock files". Expanded against the 68 names it gives **37 files plus two of the four `sect8_*_ls` files = 39, not 38**. The original 30-file list was not recorded: it is not in commit `df2204820`'s message, CONTENTS, any ledger, or `slurm_logs/isa_backlog_2026-1[01]-*`. So the table marks the class list, and this task re-read all 68, both the 38/39 the earlier audit skipped and the 30 it read.

Method (`scripts-eth2192/fetch_inventory.py`, `values.py`, `analysis2.py`):
- every file's metadata via `pyreadstat ... metadataonly=True`;
- a candidate screen of every column by name, label, value-label text (EC and Gregorian month names) and Stata `%t` format (`ana/cand.py`, 505 hits);
- the **values** of every non-numeric column in all 68 files, 1,985 columns (`analysis2.json`). The rule: a column that `pyreadstat.read_dta(..., apply_value_formats=False)` returns with a non-numeric dtype in this venv. By the readstat types saved in `meta/*.json`, the 68 files hold 2,544 columns, of which 833 are Stata string columns (the review's value scan covered the same 833); the other 1,711 are numeric types. A string column cannot come back numeric, so the 1,985 include all 833 string columns plus 1,152 numeric-typed columns that this reader returned with a non-numeric dtype, which were scanned as text too. Why those 1,152 came back that way was not established. The review counts 1,872 non-numeric columns as read by `get_dataframe` and 1,883 "from metadata"; the 1,883 is not reconciled here. The posted comment's "every text column (1,985 columns)" should read "833 string columns, within 1,985 scanned". The first pass in `values.py` tested `dtype == object`, which no pandas-3 string column satisfies, so its scan is empty and is superseded;
- the values of every numeric calendar-point field listed below.

No `%t` formatted column exists in any file.

"Other name/label hits" counts columns that match the screen but are durations, reference periods or counts ("last 7 days", "how many months", hours, ages in years), not points in time.

| # | file | rows | cols | v04 dict | calendar-point fields (what the values hold) | other name/label hits | CONTENTS #1055 list |
|---|------|-----:|-----:|----------|-----------------------------------------------|---:|---|
| 1 | `cons_agg_w5.dta` | 4,959 | 22 | same | none | 8 | listed not scanned |
| 2 | `crop_cf_wave5.dta` | 1,175 | 12 | same | none | 0 | not listed |
| 3 | `eth_householdgeovariables_y5.dta` | 4,890 | 52 | same | none (2021 dekad / day-of-year climate fields) | 18 | not listed |
| 4 | `food_cf_wave5.dta` | 1,269 | 13 | same | none | 0 | listed not scanned |
| 5 | `Pub_ETH_PlotGeovariables_Y5.dta` | 14,399 | 9 | same | none | 0 | not listed |
| 6 | `sect01a_com_w5.dta` | 433 | 11 | same | none (`saq21` branch code **CONFIDENTIAL** 433) | 0 | listed not scanned |
| 7 | `sect01b_com_w5.dta` | 433 | 23 | same | none | 0 | listed not scanned |
| 8 | `sect02_com_w5.dta` | 2,335 | 19 | same | none | 1 | listed not scanned |
| 9 | `sect03_com_w5.dta` | 433 | 36 | same | none | 0 | listed not scanned |
| 10 | `sect04_com_w5.dta` | 433 | 106 | same | none | 9 | listed not scanned |
| 11 | `sect05_com_w5.dta` | 433 | 27 | same | none | 0 | listed not scanned |
| 12 | `sect06_com_w5.dta` | 433 | 69 | same | `cs6q03_1-3` planting months, `cs6q04_1-3` harvest months (seasonal, not dates); `cs6q06/07` rains began/ended (relative) | 17 | listed not scanned |
| 13 | `sect07_com_w5.dta` | 668 | 18 | same | `interview__key` (Survey Solutions key, not a date); `cs7q02` event year (EC) | 0 | listed not scanned |
| 14 | `sect08_com_w5.dta` | 4,763 | 34 | same | none | 0 | listed not scanned |
| 15 | `sect09_com_w5.dta` | 433 | 26 | same | `cs9q12a/b` PSNP list update month/year (EC) | 4 | listed not scanned |
| 16 | `sect10_ph_w5.dta` | 13,608 | 59 | same | none | 19 | not listed |
| 17 | `sect10a_com_w5.dta` | 433 | 19 | same | `cs10q04a/b/c` **date of price data collection**, day/month/year EC (432 valid, §F); `cs10q05__Timestamp` market GPS timestamp **CONFIDENTIAL** 433 | 0 | listed not scanned |
| 18 | `sect10a_hh_w5.dta` | 4,959 | 69 | same | none | 18 | not listed |
| 19 | `sect10b_com_w5.dta` | 27,155 | 16 | same | none | 2 | listed not scanned |
| 20 | `sect11_com_w5.dta` | 3,464 | 43 | same | `cs11q10_1-4` months machines used (seasonal) | 3 | listed not scanned |
| 21 | `sect11_hh_w5.dta` | 183,483 | 17 | same | none | 1 | not listed |
| 22 | `sect11_ph_w5.dta` | 7,534 | 75 | same | `s11q02a1/a2/b1/b2` production period begin/end year+month (EC); `s11q14a/b` month/year most crop sold (EC) | 3 | not listed |
| 23 | `sect12_com_w5.dta` | 433 | 15 | same | `cs12q03` year video extension introduced | 0 | listed not scanned |
| 24 | `sect12a_hh_w5.dta` | 4,959 | 20 | same | none | 8 | listed not scanned |
| 25 | `sect12b1_hh_w5.dta` | 1,551 | 68 | same | `s12bq08a/b` NFE start month/year (EC); `s12bq11_1-3` peak months (seasonal) | 23 | listed not scanned |
| 26 | `sect12b2_hh_w5.dta` | 3,518 | 16 | same | none | 1 | listed not scanned |
| 27 | `sect12c_hh_w5.dta` | 1,096 | 32 | same | none | 7 | listed not scanned |
| 28 | `sect12c_q1_hh_w5.dta` | 2,875 | 13 | same | none | 1 | listed not scanned |
| 29 | `sect12d_hh_w5.dta` | 46,000 | 21 | same | none | 4 | listed not scanned |
| 30 | `sect12e_hh_w5.dta` | 49,590 | 27 | same | `s12eq02` last year a climate event was experienced | 7 | listed not scanned |
| 31 | `sect12f_hh_w5.dta` | 4,959 | 17 | same | none | 0 | listed not scanned |
| 32 | `sect13_hh_w5.dta` | 69,426 | 21 | same | none | 2 | listed not scanned |
| 33 | `sect14_hh_w5.dta` | 14,877 | 30 | same | none | 1 | listed not scanned |
| 34 | `sect15a_hh_w5.dta` | 4,959 | 29 | same | none | 4 | listed not scanned |
| 35 | `sect15b_hh_w5.dta` | 1,033 | 30 | same | `s15q06a/b` **loan obtained month/year (EC)**, 1,033 rows; `s15q09a/b` expected repayment month/year | 4 | listed not scanned |
| 36 | `sect1_hh_w5.dta` | 25,374 | 63 | same | `s1q24a/b` **month/year member left (EC)** with `s1q30` months away; `s1q03a/b` age in years + months (months for under-8s) | 3 | not listed |
| 37 | `sect1_ph_w5.dta` | 9,058 | 21 | same | none | 1 | not listed |
| 38 | `sect1_pp_w5.dta` | 12,117 | 23 | same | none (`s1q01a` "added on this visit") | 2 | not listed |
| 39 | `sect2_hh_w5.dta` | 22,688 | 43 | same | none | 18 | not listed |
| 40 | `sect2_pp_w5.dta` | 6,594 | 54 | same | none | 2 | not listed |
| 41 | `sect3_hh_w5.dta` | 22,688 | 69 | 22688x68 (`s3q34_a` misfiled, §A) | `s3q34_a/b/c` **child date of birth, EC** (3,966 rows, years 2006-2014 EC; source `s3q35`: parent 3,403, birth certificate 310, vaccination card 218) | 20 | not listed |
| 42 | `sect3_pp_w5.dta` | 14,878 | 145 | same | `s3q09__Timestamp` field GPS timestamp **CONFIDENTIAL** 14,747, blank 131 | 40 | not listed |
| 43 | `sect3b_hh_w5.dta` | 22,688 | 23 | same | none | 2 | listed not scanned |
| 44 | `sect4_hh_w5.dta` | 22,688 | 82 | same | none | 47 | not listed |
| 45 | `sect4_pp_w5.dta` | 14,239 | 62 | same | `s4q13a/b` planting month/year (EC) | 4 | not listed |
| 46 | `sect5_pp_w5.dta` | 7,733 | 36 | same | none | 2 | not listed |
| 47 | `sect5a_hh_w5.dta` | 22,688 | 91 | same | none | 27 | listed not scanned |
| 48 | `sect5b_hh_w5.dta` | 22,688 | 60 | same | none | 9 | listed not scanned |
| 49 | `sect6a_hh_w5.dta` | 366,966 | 28 | same | **none**: the 7-day food module carries no date of any kind | 3 | not listed |
| 50 | `sect6b2_hh_w5.dta` | 4,959 | 13 | same | none | 1 | listed not scanned |
| 51 | `sect6b3_hh_w5.dta` | 7,692 | 15 | same | none | 1 | listed not scanned |
| 52 | `sect6b4_hh_w5.dta` | 39,672 | 19 | same | none | 1 | listed not scanned |
| 53 | `sect6c_hh_w5.dta` | 22,688 | 47 | same | none (dietary quality, "yesterday": a 24-hour recall, also undated) | 1 | listed not scanned |
| 54 | `sect7_pp_w5.dta` | 2,110 | 88 | same | none | 15 | not listed |
| 55 | `sect7a_hh_w5.dta` | 59,508 | 15 | same | none | 3 | listed not scanned |
| 56 | `sect7b_hh_w5.dta` | 64,467 | 15 | same | none | 3 | listed not scanned |
| 57 | `sect8_1_ls_w5.dta` | 31,776 | 25 | same | none | 0 | livestock: 2 of 4 listed |
| 58 | `sect8_2_ls_w5.dta` | 28,400 | 36 | same | none | 14 | livestock: 2 of 4 listed |
| 59 | `sect8_3_ls_w5.dta` | 10,650 | 81 | same | none | 30 | livestock: 2 of 4 listed |
| 60 | `sect8_4_ls_w5.dta` | 28,400 | 42 | same | none | 17 | livestock: 2 of 4 listed |
| 61 | `sect8_hh_w5.dta` | 4,959 | 24 | same | none | 8 | not listed |
| 62 | `sect9_hh_w5.dta` | 94,221 | 25 | same | none | 1 | not listed |
| 63 | `sect9_ph_w5.dta` | 13,772 | 48 | same | `s9q08a/b` harvest start/end month (EC) | 0 | not listed |
| 64 | `sect9a_pp_w5.dta` | 14,239 | 26 | same | `sccq02` crop-cut date: ISO 2,512 rows, `##N/A##` 1, blank 11,726 (PP visit; mostly 2021-10..2022-02) | 0 | not listed |
| 65 | `sect_cover_hh_w5.dta` | 4,959 | 25 | same | `saq19__Timestamp` GPS timestamp **CONFIDENTIAL** 4,926, blank 33; `interview__key` / `interview__id` (identifiers, not dates); **no Q20 variable** | 1 | not listed |
| 66 | `sect_cover_ls_w5.dta` | 2,110 | 29 | same | `InterviewDate` (Q20): ISO 2,060 rows (2021-09 1, -10 834, -11 615, -12 550, 2022-01 45, -02 12, -03 1, 2022-12 2), `##N/A##` 50; `saq19__Timestamp` **CONFIDENTIAL** 2,110 | 1 | not listed |
| 67 | `sect_cover_ph_w5.dta` | 1,596 | 28 | same | `InterviewDate` (Q20): ISO 1,484 rows (2022-03 10, -04 1,169, -05 268, -06 18, -07 1; 2014-01 9, 2014-04 2, 2014-07 7), `##N/A##` 112 (served today); `saq19__Timestamp` **CONFIDENTIAL** 1,596 | 1 | not listed |
| 68 | `sect_cover_pp_w5.dta` | 2,110 | 29 | 2110x30 (`s3q34_a` misfiled, §A) | `InterviewDate` (Q20): **CONFIDENTIAL** 2,110; `saq19__Timestamp` **CONFIDENTIAL** 2,110 | 1 | not listed |

Values classified by the string scan (84 columns with a date-like, `CONFIDENTIAL` or `##N/A##` value):
- names, GPS and branch codes are **CONFIDENTIAL** in every cover;
- the only parseable dates are PH and LS `InterviewDate` and `sccq02`;
- the `XX-XX-XX-XX` `interview__key` values matched the slash-date pattern and are identifiers, not dates;
- the rest are `##N/A##` in `*_os` text fields.

## C. Candidate date fields, by event

| event | variable(s) | released? | what it can say |
|---|---|---|---|
| household interview (HH questionnaire) | Cover Q20 (questionnaire row 37) | **no variable in the release** (v03 data or v04 dictionary) | nothing |
| | `sect_cover_hh_w5.saq19__Timestamp` | redacted (4,926) / blank (33) | nothing |
| food module (6A, 7-day) | none in `sect6a_hh_w5` | no | nothing |
| holder visit, PP | `sect_cover_pp_w5.InterviewDate` | redacted (2,110) | nothing |
| holder visit, livestock (PP round) | `sect_cover_ls_w5.InterviewDate` | yes, 2,060 rows | Sep 2021-Mar 2022 visit |
| holder visit, PH | `sect_cover_ph_w5.InterviewDate` | yes, 1,484 rows | holder's PH day (served today) |
| crop cut (PP round) | `sect9a_pp_w5.sccq02` | yes, 2,512 rows | PP-round day |
| market price visit | `sect10a_com_w5.cs10q04a/b/c` | yes, 432 EAs (EC) | supervisor's price day per EA |
| past events (bound Section 1 / 15 contact) | `s1q24a/b` + `s1q30`; `s15q06a/b`; `s12bq08a/b` | yes (EC month/year) | lower bounds on that section's contact |
| age/DOB (bounds Section 1/3 contact) | `s1q03a/b` + `s3q34_a/b/c` | yes | a one-month bracket, unreliable (§H) |

## D. Questionnaire, manual and documents: quotes with locators

Held documents (DVC sidecar md5s verified):
- BID 78630 `ess5_basic_information_document_final.pdf` `4949ee8c...`
- HH questionnaire 78626 `esps_w5_hh_questionnaire_english.xls` `3b06b795...`
- PH questionnaire 78628 `f40efaca...`
- community questionnaire 78629 `5ac9b3f8...`
- manual 78631 `8b6ffdd8...`
- survey report 78643 `8e01ca3b...`
- generated DDI PDF `6c269568...`

BID pages: printed page = PDF page. Manual household part: printed = PDF − 1; its community chapter restarts at 0.

- **HH questionnaire, Cover sheet, row 37** (cell A37): "20. INTERVIEWER: Please record the date of the interview." K37: "[DATE / MONTH / YEAR]". A45: "21. BRANCH NAME & CODE".
- **Manual, PDF p. 20 (printed 19)**, household cover: "Q20. Interview date: Record the date, month, and year of the interview.   In addition, the enumerator shall also, after completing each visit of the household, make note of observations on the interview. That is, after each visit, the enumerator shall enter notes about the interview and record any special information that will be helpful for supervisors and the analysis of the questionnaire". The words "each visit of the household" admit several contacts per household.
- **Manual, PDF p. 69 (printed 68)**, PH cover: "Q20. Date of interview: The date the survey was conducted is entered here."
- **Manual §3.17, PDF p. 17 (printed 16)**: "Past One Week (Last 7 days) | The 7 days prior to the interview. If the interview is done on a Wednesday, the last 7 days are the days since the previous Wednesday."
- **Manual, PDF p. 37 (printed 36)**, Section 6A: "Respondent: Individual primarily responsible for the preparation of food." There is no date instruction.
- **HH questionnaire, Sect6A sheet**: A1 "SECTION 6A: FOOD LAST 7 DAYS"; B6 "Over the past one week (7 days) ...". There is no date field.
- **BID §4.2, PDF/printed p. 14-15**: "ESPS-5 was conducted in two visits, following the AgSS field schedule. For rural households, in the first visit, between September 2021 and January 2022, the post-planting agriculture and livestock, questionnaires were administered. In the second visit, between April and June 2022, the post-harvest agriculture, household, and community questionnaires were administered. For urban households, there was a single visit, between April and June 2022, to administer the household and community questionnaires."
- **BID Table 4.1 "ESPS-5 Fieldwork Timeline", p. 15**: columns Sept Oct Nov Dec Jan Feb Apr May Jun (no March column). By the geometry of the filled cells: PP & livestock Sept-Jan; crop cut Oct-Jan; post-harvest Apr, May, Jun; household and community Apr, May, Jun. The fill colours could not be read (every fill reports `rg 0 0 0`), so the shading is inferred from the cell geometry. The table does not show mid-May.
- **BID p. 15**: "The questionnaire also collected commodity price information from one or two nearby markets with the help of sellers there." Also: "Resident enumerators administered the household, agricultural (post-planting and post-harvest), and livestock questionnaires in rural areas, except for the Afar and Somali regions. A resident enumerator was assigned for each EA and lived there for the entire survey period, from September 2021 to June 2022. ... Mobile enumerator teams covered all Afar and Somali EAs."
- **BID p. 16**: "One field supervisor managed the work of enumerators in two to four EAs and also administered community questionnaires in each of the EAs." §4.3: "The last visit was combined with community interviews conducted by the supervisors." "... limited their visits to the post-harvest data collection period, April to June 2022."
- **BID §7, p. 22**: "In addition, 248 rural households were not accessible during the PP visit but were interviewed during the PH and HH visit." "Fieldwork challenges between PP and HH visits: 11 households left their locations after the PP visit and 29 were in EAs that were not accessible during the second visit for a variety of reasons. For these 40 households only PP and livestock data are available." "**Change in fieldwork schedule: In 2021/22, the main fasting period of Christians and Muslims were in the month of April. Therefore, to avoid collecting consumption data during fasting and festive periods, the consumption module was administered after mid- May.**"
- **Survey report 78643, PDF p. 20 (printed 6), §1.3 B Fieldwork**: the same two-visit text ("ESPS-5 was conducted in two visits ... and in a single visit in urban areas ... In the second visit, between April and June 2022, the post-harvest agriculture, household, and community questionnaires were administered."). No mid-May or fasting statement appears anywhere in the report: grep for "mid-May", "fasting" and "festive" found nothing.
- **DDI (generated PDF, v03 dictionary)**: `InterviewDate` "20. Date of Interview" appears only in the PP, PH and LS covers. Collection situation and dates are as in §A. No mid-May statement.
- **Community questionnaire, sheet `Sect10-Prices `**: A1 "SECTION 10: MARKET PRICES"; A3 "1. Location of main source:"; S3 "4. Date of price data collection:"; B6 "GPS COORDINATES OF THE MARKET (UTM READING)". Cover: "8. Supervisor Name".
- **Manual, community chapter PDF p. 108 (printed 4)**: "SECTION 10: MARKET PRICES This section is about the market prices of selected items. You should collect prices from the local market in the community. You should also capture the GPS coordinates ... of the local markets where the prices are collected. ... record the unit of the item you measured, the weight in Kgs, and the price that one unit of the item sells for in the market." Community cover Q8-Q10 (PDF p. 104): staff "write their names, signatures, and dates right after accomplishing the job". Those dates are not in the release.
- **Roster age, HH questionnaire Flap E4**: "If 8 years and over give YEARS only. If less than 8 years in age give YEARS and MONTHS". **Sect3 AO4**: "In what day, month, and year was [NAME] born? CHECK THAT AGE IN QUESTION 3 OF THE ROSTER AND YEAR OF BIRTH REPOTRED HERE ARE CONSISTENT. RECORD DATE OF BIRTH IN ETHIOPIAN CALANDER".

## E. The four events, kept apart

| event | dates released | documented window | does documented sequencing bound the 6A interview? |
|---|---|---|---|
| **household interview** (HH questionnaire, all sections) | none: Q20 asked, not released; GPS timestamp redacted | Apr-Jun 2022, rural and urban (BID §4.2; report §1.3; DDI) | it is the container. **Rural:** the manual's "after completing each visit of the household", the event months (§H) and BID §7 together indicate **more than one contact**, with Sections 1/15 mostly before about 9 May (weaker in Afar and Somali, which mobile teams covered: 431 rural households). **Urban:** BID §4.2 says "a single visit"; BID §7, the urban meat share and the urban departure months point to 6A after Section 1, without confirming mid-May (§6 Q6) |
| **food module** (6A, 7-day recall) | none | **after mid-May** (BID §7 p. 22, sole source; day not stated) to 30 Jun 2022 (end of the Apr-Jun window) | yes, but only documentarily: interview in (≈15 May, 30 Jun 2022]; recall in about [8 May, 30 Jun 2022]. The day of "mid-May" is not given and nothing in the data confirms either end. The 30 June end is documentary too: one PH date is 2022-07-01, and the PH window also says April-June. **Rural data (§G) show only "not during Lent", i.e. after about 24 April**; mid-May rests on the BID alone. **Urban:** the meat level (§G) also suggests not in Lent; the window rests on BID §7 alone. Cautious bound for anyone: the whole Apr-Jun visit, recall from about 25 March |
| **holder visit** (PH) | `InterviewDate`, holder grain; 1,456 rural households in window (§I) | Apr-Jun 2022 ("second visit") | **no**. The BID says the PH, household and community questionnaires were administered in the same visit (round), not on the same day. 86% of PH dates are before 9 May, earlier than the documented 6A window. The fasting test (§G) indicates that most early-PH households were not asked 6A in the week after their PH date |
| **holder visit** (PP / LS, first round) | PP redacted; LS 2,060 rows, Sep 2021-Mar 2022 | Sep 2021-Jan 2022 | no (a different round) |
| **market / community price visit** | `cs10q04a/b/c`, 432 EAs (§F) | Apr-Jun 2022 (community questionnaire with the "last visit"; supervisors) | **no**. A supervisor's market day for the EA, not a household's; it falls inside its EA's PH-date range in 78 of 170 EAs |

A shared visit or enumeration area alone does not establish the day. No row of this table infers one from the other.

## F. Community price dates: the calendar settled before any inference

- `cs10q04c` (year) is 2014 on 432 EAs and NaN on 1. 2014 cannot be the Gregorian year of a 2021-22 survey, so it is EC 2014 (11 Sep 2021 to 10 Sep 2022).
- `cs10q04b` (month) value labels run '1. September' ... '12. August', '13. Pagume'. The thirteenth month is Ethiopian, so these are EC month numbers with approximate Gregorian names. Values: 8 (Miazia) 344, 9 (Ginbot) 82, 6 (Yekatit) 4, 7 (Megabit) 2, NaN 1.
- `cs10q04a` (day): 1-30, with no 31 (EC months have 30 days).
- Converted with `ethiopian_to_gregorian`: 2022-02-13 to 2022-06-02.
  - By month: Feb 3, Mar 3, Apr 225, May 200, Jun 1.
  - Quantiles: median 29 Apr, IQR 20 Apr-6 May.
  - Timing: 350 of 432 before 9 May, 406 before 15 May.
  - By area: rural EAs Apr 134 / May 80; urban EAs Apr 91 / May 120.
- Alternative reading: if the month labels were Gregorian, each date would move **7-9 days earlier** (Miazia 1 = 9 April, Ginbot 1 = 9 May, Yekatit 1 = 8 February, Megabit 1 = 10 March 2022). The EC year and the 13th month rule that reading out.
- Protocol: supervisors administered the community questionnaire (BID p. 16) and collected prices "from one or two nearby markets with the help of sellers there" (BID p. 15), "from the local market in the community" (manual community PDF p. 108). The market GPS timestamp is redacted.
- Relation to holders: of the 170 EAs with both a price date and in-window PH dates, the price date minus the EA's first PH date has median +13 days (5%-95%: -16 to +36). The price date lies within the EA's [first, last] PH date in **78 of 170**, counting by calendar day with both ends included; comparing the midnight price date with the PH timestamps gives 74.
- Households in EAs with a price date: rural 2,267 of 2,285 and urban 2,662 of 2,674. This is an EA-level date of a different event.

## G. Fasting test: aggregate, indirect evidence on whether 6A shared the PH day

The break dates come from cited sources:
- Ethiopian Orthodox Easter (Fasika) 2022 = **24 April 2022**: by Julian computus (Julian 11 April + 13 days), and Fana BC, "Addis Ababa, April 23, 2022 (FBC) – Prime Minister Abiy Ahmed has extended Easter best wishes to all Christians on the eve", https://www.fanamc.com/english/pm-abiy-ahmed-extends-easter-best-wishes-to-all-christians/.
- Great Lent (Hudade / Abiy Tsom) is the 55 days before Easter, so it began 28 February 2022.
- BID §7 itself says "the main fasting period of Christians and Muslims were in the month of April".

If 6A was asked on the PH day, an Orthodox-headed household dated on or before 16 April had a recall week wholly inside Lent. If 6A was asked after mid-May (BID), there should be no relation with the PH date.

Calibration on the same instrument, from ESS3 (2015-16), whose household covers carry contact dates (`hh_saq13/17/21`, EC 2008). Orthodox Easter 2016 = 1 May by computus, so Lent ran 7 March to 30 April 2016. The measure is the share of households reporting any meat (goat/mutton, beef, poultry: items 180-182) in 5A, by first-contact date. Dates are converted with the own converter of §3 (`w3cal2.py`, `$SUE_OUT/w3cal2.json`, `w3cal2.log`).

**Corrected after the PR #2198 review.** The first version of this table used `calendars.ethiopian_to_gregorian`, which was one day early on every day of EC 2008 before GH #2204 (§2). It gave Orthodox 0.319 (n=2,128) before Lent and 0.107 (n=177) in Lent, Protestant 0.238 (826) / 0.308 (39), Muslim 0.172 (1,280) / 0.347 (75), and Orthodox any animal product 0.555 / 0.322. `w3cal2.py` reproduces those figures exactly with the library converter, so the calendar is the whole difference. The review's figures with correct dates match the table below in every cell it reports.

All areas:

| ESS3 head's religion | recall before Lent (first contact ≤ 6 Mar) | recall in Lent (first contact 14 Mar-30 Apr) |
|---|---|---|
| Orthodox | 0.313 (656 of 2,093); any animal product 0.551 | **0.115 (22 of 192)**; any animal product 0.339 |
| Protestant | 0.234 (816) | 0.333 (42) |
| Muslim | 0.174 (1,266) | 0.373 (83) |

The all-areas benchmark pools areas, while the W5 comparison below is rural: 157 of the 192 Orthodox in-Lent households are in towns (139 medium/large, 18 small), and 35 are rural. By area, Orthodox:

| ESS3 area (cover `rural`) | before Lent | in Lent |
|---|---|---|
| rural | 0.206 (264 of 1,283) | **0.000 (0 of 35)**; any animal product 0.171 |
| towns (small + medium/large) | 0.484 (392 of 810) | 0.140 (22 of 157) |
| small town | 0.385 (226) | 0.000 (18) |
| medium/large town | 0.522 (584) | 0.158 (139) |

Rural Protestant 0.169 (645) / 0.182 (11); rural Muslim 0.129 (1,018) / 0.200 (35).

In ESS3, Lent cuts Orthodox meat reporting by about two thirds over all areas, and to nothing among the 35 rural in-Lent households (a small n). Protestants and Muslims show no such cut. Towns report meat far more often than rural areas outside Lent, which is why the area split matters for the urban comparison in §6 Q6.

W5, rural households, head's religion, share reporting meat (goat/mutton, beef, poultry, camel) in 6A, by household PH date (`$SUE_OUT/fasting.json`):

| W5 PH-date bin | Orthodox meat (any animal) | n | Protestant meat | n | Muslim meat | n |
|---|---|---:|---|---:|---|---:|
| ≤ 16 Apr (recall in Lent if 6A = PH day) | **0.359** (0.584) | 298 | 0.108 | 204 | 0.291 | 309 |
| 17-24 Apr (Holy Week) | 0.226 (0.565) | 62 | 0.091 | 77 | 0.229 | 118 |
| 25 Apr-1 May (Easter week) | 0.348 (0.522) | 23 | 0.043 | 23 | 0.224 | 49 |
| 2-15 May | 0.381 (0.524) | 63 | 0.170 | 53 | 0.263 | 76 |
| ≥ 16 May | 0.250 (0.450) | 20 | 0.429 | 21 | 0.118 | 34 |
| rural, no in-window PH date | 0.327 (0.551) | 147 | 0.117 | 77 | 0.296 | 595 |
| urban (no PH visit) | 0.512 (0.703) | 1,376 | 0.339 | 439 | 0.498 | 827 |

Within Amhara (region 3), Orthodox households with a PH date in the week 10-16 April report meat at 0.376 (n=165).

Reading:
- Orthodox households whose PH date implies a recall wholly inside Lent report meat as often as those dated in May (0.359 against 0.381, n=63), and three times as often as ESS3's all-areas in-Lent benchmark (0.115). Against ESS3's rural in-Lent figure (0 of 35) the contrast is starker. Pooling the two wholly-in-Lent bins (PH date to 24 April) gives 0.336 (121 of 360), and the reading survives.
- An illustrative mixture only: take ESS3's in-Lent rate as a Lent-week benchmark, and the 2-15 May PH bin (n=63; its own food date is unknown) as "normal". At most a minority of the ≤ 16 April Orthodox households could then have had a Lent recall week. The two benchmarks are themselves uncertain, so no figure is offered.
- The ESS3 calibration treats the first-contact date as the food date. The GH #2141 entry in CONTENTS.org warns against exactly that ("do not read a contact date as the date of the food questions"). Its contrast is therefore aggregate evidence about Lent, not a validated per-household rule.
- The Holy-Week dip (0.226, n=62) is not matched by Protestants. It is also within the composition noise of a 62-household bin: Orthodox meat rates differ by region (SNNP Orthodox 0.04-0.07 in both April weeks).
- **Conclusion (aggregate only):** for most rural Orthodox households dated before Easter, the 6A recall week was not the week before the PH date and was not during Lent, which points to after about 24 April. That is consistent with BID §7's "after mid-May" but does not establish it. It is not a household-level date.
- **Urban (added after the PR #2198 review).** Urban households have no PH date, so there is no within-W5 contrast. The level still says something: Orthodox-headed urban households report meat in 6A at 0.512 (n=1,376), against 0.484 (n=810) in ESS3 towns before Lent and 0.140 (n=157) in Lent. So most urban 6A interviews were probably not in Lent either. This does not confirm mid-May; for urban households the window rests on BID §7 alone.

## H. Other inferences tried (none served; none in the coverage table)

**DOB + age bracket.**
- Method: a child under 8 has age in years+months (`s1q03a/b`, A months) and a DOB in EC (`s3q34_a/b/c`). The roster contact then lies in [DOB + A months, DOB + A+1 months).
- Validated on ESS3 (`hh_s1q04a/b`, `hh_s1q04g_1-3`, first-contact date; own converter, `w3cal2.py`): for 332 children under 8 with months under 12 and a birth year from 1995 to 2010, the bracket holds the first contact in **42.8% (142)**. First contact minus the bracket start has median +2 days, IQR -14..+19, and 10%/90% -231/+49 days. This is the PR #2198 review's figure and filter.
  - Corrected after that review. The first version gave 40.1% of 339 (any contact 46.9%), with the library converter (one day early in EC 2008) and a looser filter. The 7 extra children have months = 12 or birth years such as 2, 20, 200 and 204. With the own converter and the looser filter the share is 42.2% (143 of 339); with the library converter and the review's filter, 40.7% (135 of 332). The any-contact share was not recomputed and is withdrawn.
- W5 against PH dates (own converter, `w5_recal.py`): 1,465 children in 860 households, 17.7% (259) inside, median -12 days, IQR -146..+30. Intersected within household, the brackets are consistent in 1,677 of 2,463 households, and the PH date falls inside in 93 of 531.
  - Not stated by the review, which found W5 unaffected because EC 2014 converts correctly: 1,107 of the 3,966 W5 birth dates fall in EC 2008 or 2012, and move one day later with the correct converter. The first version, with the library converter, gave 17.8% (261), 1,676 and 93 of 530. The midpoints below do not move.
- Because the method misses 57% of true dates in ESS3, W5's lower hit rate cannot separate "the method fails" from "the roster contact was not the PH day".
- In aggregate, W5's bracket midpoints centre on 12 May (rural) and 9 May (urban). After ESS3's offset, the roster contact centres on late April for both areas.
- **Not usable at household level.**

**Mover interval.**
- `s1q24a/b` (month/year left, EC) plus `s1q30` (months since left) gives 2,128 movers in 1,312 households.
- The bracket holds the PH date for 338 of 848 movers (39.9%), median PH minus bracket start +5 days. Unchanged with the own converter (`w5_recal.py`), although 587 departure months, all in EC 2012, start one day later.
- Not validated on ESS3. It bounds the Section 1 contact, not 6A.

**Event lower bounds.**
- Sources: loan obtained (`s15q06a/b`, 1,032 with a valid date; label "6. When was the loan obtained within the past 12 months? (MONTH EC)") and member left (`s1q24`).
- 2,040 households have one. Only 121 of those bounds fall on or after 1 April 2022, and 6 on or after 9 May. 10 "left" EC months begin after 30 June 2022, and 6 after 31 July (data errors or calendar slips).
- By EC month and area:

| EC month (Gregorian start) | loans rural / urban | members left rural / urban |
|---|---|---|
| Yekatit (8 Feb) | 47 / 71 | 66 / 23 |
| Megabit (10 Mar) | 59 / 104 | 48 / 27 |
| Miazia (9 Apr) | 48 / 54 | 9 / 5 |
| Ginbot (9 May) | **0 / 0** | 1 / 1 |

- **The loan months fill exactly twelve whole months** (disclosed after the PR #2198 review; `w3cal2.py`). All 1,032 dated loans fall from Ginbot 2013 to Miazia 2014: Ginbot 2013 34, Sene 29, Hamle 33, Nehase 31, then Meskerem 2014 123 ... Megabit 163, Miazia 102. There are none in Miazia 2013, Pagume 2013 or Ginbot 2014. Two readings fit, and the release does not separate them:
  - Section 15 was answered in Miazia, with the interview month counted as one of the twelve (the first version's reading);
  - the twelve-month window was fixed for everyone, so no Ginbot loan could be recorded, whatever the interview date.
  - The documents do not settle it. The form (Sect15, Q1 "Over the past 12 months ...", Q6 "When was the loan obtained within the past 12 months? REPORT THE MOST RECENT IF MORE THAN ONE") and the manual (PDF p. 62-63, printed p. 61-62: "over the past 12 months"; Q6 "Make sure to write both the month and year of the loan according to the Ethiopian calendar") word the window relative to the interview and give no calendar range. A range fixed in the CAPI program would show in neither.
- Other fields favour the first reading:
  - Expected repayment months of unpaid loans (`s15q08` = 2, `s15q09a/b`; 528 loans) jump at Miazia: Megabit 6, Miazia 46, Ginbot 80, Sene 86. Rural 4 / 18 / 35, urban 2 / 28 / 45.
  - Departures (`s1q24a/b`) fall from 75 in Megabit to 14 in Miazia and 2 in Ginbot.
  - The review reports that ESS4 has no such edge (76 of 832 loans in the interview month, 9 after it) and that its repayment jump comes at the interview month (5, then 45). Not reproduced here.
- **Fields that disagree** (also added after the review):
  - 11 departures are dated Sene to Pagume 2014 (Sene 1, Hamle 4, Nehase 5, Pagume 1), more than Ginbot's 2.
  - Non-farm enterprise start month (`s12bq08a/b`, listed in §C, not used in the first version): 13 enterprises in 13 households started in Ginbot (8) or Sene (5) 2014. 10 of them are in one Benishangul Gumuz EA, `060206088800203` (5 Ginbot, 5 Sene), whose PH dates run 18-29 April 2022. The other 3 are one urban Somali household (Ginbot) and two rural Harar households (Ginbot). If the months are right, Section 12B was answered after 9 May for those households, and in that EA after 8 June for 5.
- So the credit section (and, more weakly, the roster) was mostly answered before about 9 May, though not for every household.
- **Rural:** together with BID §7 and §G, this means the household questionnaire was split across contacts, with 6A later. Mobile enumerator teams rather than resident enumerators covered Afar and Somali (BID p. 15): 431 of the 2,285 rural households (Afar 117, Somali 314), where this reading is weaker.
- **Urban:** BID §4.2 says "a single visit". The urban departures (27, 5, 1) are better evidence than the urban loans (104, 54, 0), which carry the twelve-month caveat. With the urban meat level (§G), they suggest urban 6A also came after Section 1, as BID §7 implies, without confirming mid-May (§6 Q6).
- None of this dates any one household's 6A.

## I. Coverage

Base: the 4,959 households of `sect_cover_hh_w5` (2,285 rural, 2,674 urban), every one of which has 6A rows.

Reconciliation with CONTENTS's "1,475 of 2,325 Rural":
- `sample()` adds the 40 PP/LS-only households (2,285 + 40 = 2,325).
- The 1,475 PH-dated households are 1,474 in the household cover plus one, `040804088800112044` (2022-06-01), with no household cover and no 6A.
- 40 PP-cover households are not in the household cover, matching BID §7's 40 with "only PP and livestock data". 4 of them also have PH-cover rows: `040804088800112044` (2022-06-01) and three `##N/A##` (`050205088802405026`, `050606088800801139`, `120105088800804081`). So they are among the 40, not in addition to them (corrected after the PR #2198 review), and the PH rows sit oddly with the BID's wording.

What each group can be given for the **6A interview date**:

| group | households | exact date | month | household-specific interval | documentary interval only (6A after mid-May to 30 Jun 2022) | where sources disagree |
|---|---:|---:|---:|---:|---:|---|
| rural, PH date in window | 1,456 | 0 | 0 | 0 | 1,456 | PH date ≠ 6A date: 1,252 (86%) before 9 May, 1,380 (95%) before 16 May; fasting test (§G) |
| rural, PH date only outside the window (2014-01/-04/-07; 7 possibly EC) | 18 | 0 | 0 | 0 | 18 | the date itself is suspect (CONTENTS.org:3752-3820); `numeraire=` converts these 18 at the 2014 factor (§6 Q2) |
| rural, PH row but `##N/A##` | 103 | 0 | 0 | 0 | 103 | — |
| rural, no PH row (no post-harvest holder interview) | 708 | 0 | 0 | 0 | 708 | — |
| urban | 2,674 | 0 | 0 | 0 | 2,674 | — |
| **total** | **4,959** | **0** | **0** | **0** | **4,959** | |

Increments over what is served today:
- None at household level. The served `interview_date` (1,475 rural households, 1,474 of them with food data) is unchanged, and it is the holder visit, not 6A.
- The documentary interval is new **information**, not a new date. One interval covers every household, and it is recorded in prose only (CONTENTS entry; §6 Q1). For urban households it rests on BID §7 alone (§6 Q6).
- EA price dates exist for 2,267 rural and 2,662 urban households' EAs. They date a different event (§F) and are not a bound on 6A.

## J. Public records (time-boxed; web pages treated as data)

Searched: World Bank catalog 6161, study description, related materials and the API listed in §A (`https://microdata.worldbank.org/index.php/catalog/6161`, `/related-materials`, `/api/catalog/ETH_2021_ESPS-W5_v04_M`, variable detail `/api/catalog/ETH_2021_ESPS-W5_v04_M/variable/V{24,52,53,80,81,109,110,1870,1876}`). Also searched: a web search for the ESPS-5 consumption timing (an IHSN mirror of the catalog appeared in its results and was not opened), and the tax-module report 98963 (`https://microdata.worldbank.org/index.php/catalog/6161/download/98963`, 52 pp.).

Results:
- The only mid-May statement anywhere is BID §7.
- The catalog's variable detail for the cover dates carries no summary statistics: PH `InterviewDate` V81 is character, width 9 in the dictionary, and `cs10q04b` V1870 shows 432 valid, min 6, max 9.
- The tax report concerns 2018/19 and 2021/22 tax questions and has no fieldwork-timing text. A grep for "mid-May", "fasting", "interview date", "fieldwork", "April" and "May 2022" found nothing.
- The one web search found no LSMS-ISA note stating a W5 household or consumption date. No wider search of LSMS-ISA notes was made.
- Negative results are recorded as negative.

## K. Reproduction

Scripts are under `/global/scratch/users/ligon/tmp/sue-compute/scripts-eth2192/`: `fetch_inventory.py`, `values.py`, `analysis2.py`, `fasting.py`, `w3meta.py`, `w3cal.py`.
- Run on Slurm job 43569066, step name `s2192-inv`, 2 CPUs and 8G, through `nsrun` / `step.sh` at `04325397a`.
- Private `LSMS_DATA_DIR=/local/job43569066/data/s2192-inv`; fetches went through `get_data_file` only.
- Outputs are in `/global/scratch/users/ligon/tmp/sue-compute/out/s2192-inv/`: `analysis2.json`, `fasting.json`, `w3cal.json`, `households.csv.gz`, `com_price_dates.csv.gz`, `dob_age_*.csv.gz`, `movers.csv.gz`, `event_lower_bounds.csv.gz`, `meta/*.json`.
- The metadata-only candidate screen (`cand.py`) and document text extraction ran locally with pyreadstat-free tools (pypdf, xlrd, zipfile).

Added after the PR #2198 review (same job, step name and private data root; clone still at `04325397a`, so the served counts are at the branch base, and the branch changes docs only):
- `w3cal2.py` (1 CPU, 3G): the ESS3 calibration and child bracket with the own converter, each beside the library converter; the converter checks; the W5 loan, repayment and enterprise-start months. Output `w3cal2.json`, `w3cal2.log`. Supersedes the ESS3 figures of `w3cal.py`.
- `served_fx.py` (1 CPU, 5G, cold build in the private root): served W5 `interview_date`, `food_acquired` and `food_expenditures`, nominal and with `numeraire='FX'` and `'PPP-2017'`. Output `served_fx.json`, `served_fx.log`.
- `w5_recal.py` (local, pandas only, no `lsms_library` import): the W5 child bracket, household intersection, midpoints and mover interval with the own converter, from the saved `dob_age_*.csv.gz` and `movers.csv.gz`. Output `w5_recal.log`.
- The 78/74 price-date rule, the 18 households' dates and EAs, the 4-of-40 check and the Afar/Somali count were read locally from the saved `com_price_dates.csv.gz`, `cover_ph.csv.gz`, `cover_pp.csv.gz` and `households.csv.gz`.

## L. Comment on #2192 (as drafted; posted 2026-12-20 19:10 UTC, issue then closed)

**Superseded figures.** The text below is kept as drafted. Four of its statements were corrected or qualified after the PR #2198 review (§N): the ESS3 benchmark (10.7% and 31.9% carry a one-day calendar error; correct 11.5%, n=192, and 31.3%, n=2,093), the child bracket (40%; correct 42.8%, 142 of 332), the loan statement (the loan months fill exactly twelve whole months, so "none in Ginbot" may reflect the recall window), and the urban line (urban 6A probably came after Section 1; the window rests on BID §7 alone). The posted comment replaced this draft's "Can this close?" section with a "Closing" section (maintainer ruling, 2026-12-20): the record is in PR #2198, the conversion fallback is now GH #2197, and the open decisions were not pursued. It also repeats "the same for everyone" for the documentary interval, which the corrected CONTENTS entry qualifies for urban households.

> **Research result for #2192 (Ethiopia 2021-22 / ESPS-5): no released file dates the food questions; the only bound is documentary.**
>
> **Release.** We hold `ETH_2021_ESPS-W5_v03_M`. All 68 data files and 8 documents match their DVC sidecars. The catalog now serves `v04_M` ("Dataset updates", produced 2026-11-24) with the same 68 file names. Its dictionary has no household interview date either. Its data were not downloaded. No catalog data file is missing from our holding.
>
> **Inventory.** I read all 68 files: the 38 (by its own class list, 39) that the #1038 audit did not scan, and the 30 it did. This covered metadata for every column and the values of every text column (1,985 columns) and of every numeric calendar field. Per-file table: `.coder/ledger/2192-ethiopia-w5-dates.md` §B.
> - `sect6a_hh_w5` has no date field.
> - The household cover has no Cover-Q20 variable at all, not even a redacted one. Q20 is on the questionnaire (Cover row 37, "Please record the date of the interview") and in the manual (PDF p. 20, printed p. 19).
> - The household cover's only time field, `saq19__Timestamp`, is `**CONFIDENTIAL**` (4,926) or blank (33).
> - The dated fields are: PH `InterviewDate` (served today), LS `InterviewDate` (Sep 2021-Mar 2022), crop-cut `sccq02`, and the community price date `cs10q04a/b/c`. There are also EC event months (loans, departures, birth dates), which bound only the sections that ask them.
>
> **Sequencing.** BID §4.2 (p. 14-15) puts the household questionnaire in April-June 2022. BID §7 (p. 22) says "the consumption module was administered after mid- May" to avoid the April fasts. Only the BID says this; the survey report, the DDI and BID Table 4.1 give April-June.
>
> **The food module came later than most holder visits.**
> - 1,252 of the 1,456 in-window PH dates (86%) fall before 9 May.
> - Fasting test: Orthodox Easter was 24 April 2022. Orthodox-headed rural households whose PH date is on or before 16 April report meat in 6A at 35.9% (n=298). That is no lower than households dated in May (38.1%). In ESS3, Orthodox households whose recall fell in Lent report meat at 10.7% against 31.9% before Lent.
> - No loans in the 1,033-loan credit file were taken in Ginbot (9 May-7 June 2022), against 102 in Miazia. So Section 15 was mostly answered before about 9 May.
> - So, for rural households, the PH date does not date the 7-day recall. The data show "not during Lent" (after about 24 April); mid-May rests on the BID alone.
> - For urban households the sequence is not known. BID §4.2 says "a single visit", yet urban loans also stop at Ginbot.
>
> **Community prices.** `cs10q04a/b/c` is in the Ethiopian calendar: the year is 2014, month 13 is "Pagume" and no day exceeds 30. Converted, the dates run from 13 Feb to 2 Jun 2022 (225 in April, 200 in May). They record a supervisor's market visit and fall inside their EA's PH-date range in 78 of 170 EAs. A shared EA does not give a household's day.
>
> **Coverage of the 6A date** (4,959 households):
>
> | | households | exact | month | interval |
> |---|---:|---:|---:|---|
> | rural with PH date | 1,456 | 0 | 0 | documentary only |
> | rural without | 829 | 0 | 0 | documentary only |
> | urban | 2,674 | 0 | 0 | documentary only |
>
> The documentary interval, the same for everyone, is: 6A asked after mid-May (day not stated) to 30 June 2022, so the recall week falls between about 8 May and 30 June. Child age-plus-birth-date brackets were tried. On ESS3 they hold the true contact date only 40% of the time, so they are not usable per household.
>
> **Not found:** a released household or 6A interview date, or any statement fixing the day of "mid-May".
>
> **Can this close?** The research question is answered: there is no released date, and the bound is documentary. Three decisions remain:
> 1. whether to record that bound machine-readably, separately from `interview_date`;
> 2. whether W5 money conversion (`numeraire=`) should keep its as-of dates: the PH date for 1,474 households (mostly April 2022), and 2021-01-01 for the other 3,485;
> 3. whether to acquire `v04_M` and/or ask WB/ESS for the household Q20;
> 4. whether to serve either released exact date that is not the food date: the livestock-cover date (2,029 households, Sep 2021-Mar 2022) or the EA price date (432 EAs).
>
> No served values changed. CONTENTS.org has a dated entry (2026-12-20) after the W5 interview-date section.
>
> Sue (#2192 research)

## M. Released exact dates that are not the 6A date: what serving them would take (maintainer question, not done)

**Livestock-cover `InterviewDate`** (`sect_cover_ls_w5`, first round).
- 2,060 of 2,110 holder rows parse, covering 2,029 households. 1,989 of them are in the household cover, all rural; 539 of those have no PH date.
- 2,058 rows (2,027 households) fall in Sep 2021-Mar 2022, and 2 in Dec 2022.
- It dates the post-planting / livestock round, not the household questionnaire or 6A.
- To serve it, `interview_date` would need a second `visit` (LS = 1, PH = 2) under the canonical `(t, v, i, visit)` index. That needs a wave script or `dfs:` concatenation of two holder-grain covers, with the PH collapse rules restated. The existing window [2022-03-01, 2022-07-31] would also have to split by visit.
- It would not tell a user anything about the food recall.

**Community price date** (`sect10a_com_w5` `cs10q04a/b/c`).
- 432 of 433 EAs, in the Ethiopian calendar.
- `community_prices` (`Ethiopia/2021-22/_/community_prices.py`) reads only `sect10b_com_w5` today.
- To serve it, a cluster-grain date column in `community_prices` `(t, v, j, u)` would need declaring in `data_info.yml`. It would be parsed with `parse_datetime(calendar='ethiopian')` from y/m/d components, joined on `ea_id`, with 1 EA left NA.
- It dates the supervisor's market visit only.

The served `interview_date` would be unchanged either way. Per the brief, this task stops at the write-up.

## N. Review round 1 of PR #2198 (2026-12-20): what changed

The independent review (REQUEST_CHANGES, text only) confirmed the main finding and every W5 count it checked. Changes, all in new commits:
1. **Urban households.** The closing advice used one window "for every household" while the entry called the urban sequence unknown. The entry now keeps the one window, gives the urban evidence (§G, §H), says it rests on BID §7 alone for urban households, and gives the cautious bound (6A April-June 2022, recall from about 25 March).
2. **Money conversion.** Served counts and factors measured (`served_fx.py`; §6 Q2). The 18 out-of-window households convert at the 2014 factor (2.6x FX, 3.5x PPP-2017); factors are annual; the fallback stays with GH #2197; the 18 follow from GH #1055 / #1056.
3. **ESS3 benchmark.** `calendars.ethiopian_to_gregorian` was one day early in EC years divisible by 4 before GH #2204 (§2). The ESS3 tables and the child bracket were recomputed with an own converter (§G, §H): 11.5% (n=192) in Lent against 31.3% (n=2,093) before; rural 0 of 35 against 20.6% (n=1,283); bracket 42.8% (142 of 332). The library function was not changed here; GH #2204 fixed it.
4. **Loans.** The twelve-whole-month window is disclosed, beside repayment months and departures (§H).
5. **Enterprise start months and late departures**, which disagree, are now reported (§H).
6. **Minor:** the 4 PH-cover households are among the 40; n=63 for 38.1%; the 17-24 April bin and the pooled 33.6% (n=360); the 78/74 counting rule; mobile teams in Afar and Somali (431 rural households).

Also found while recomputing, beyond the review: the W5 child-bracket figures move slightly (17.8% to 17.7%; 1,676 to 1,677 consistent households; 93 of 530 to 93 of 531), because 1,107 W5 birth dates fall in EC 2008 or 2012. The mover interval and the bracket midpoints do not move.

### Draft correction comment for #2192 (not posted)

> **Correction to the research result above** (from the independent review of PR #2198).
>
> - **ESS3 benchmark.** The ESS3 contact dates were converted with `lsms_library.calendars.ethiopian_to_gregorian`, which returned dates one day early in Ethiopian years divisible by 4 before GH #2204; ESS3 ran in EC 2008. With correct dates, Orthodox-headed households first contacted during Lent report meat at **11.5% (n=192)**, not 10.7%, against **31.3% (n=2,093)** before Lent, not 31.9%. That benchmark pooled areas. Rural ESS3 households alone report meat at 0 of 35 in Lent against 20.6% (n=1,283) before, so the contrast with W5's rural 35.9% is stronger.
> - **Child bracket.** On ESS3 it holds the contact date 42.8% of the time (142 of 332), not 40%. It is still not usable per household.
> - **Loans.** All dated loans fall in exactly twelve whole months, Ginbot 2013 to Miazia 2014, so "none in Ginbot" may only reflect the recall window. Repayment months and departures still point to Section 15 being answered mostly before about 9 May.
> - **Urban households.** The documentary window is not equally supported for everyone: for urban households it rests on BID §7 alone. The urban meat share (51.2%, n=1,376, against 48.4% before Lent and 14.0% in Lent in ESS3 towns) and urban departures suggest urban 6A was not asked during Lent either. The cautious bound is the whole visit: 6A April-June 2022, recall from about 25 March.
>
> The conclusion is unchanged: no released file dates the food questions, and the only bound is documentary. The calendar error is being reported as its own issue. The corrected text is in PR #2198.
>
> Sue (#2192 research)

---
### Phase 3 — verification

- `CONTENTS.org` 2026-12-20 entry: OK (anchored on §4). Docs-only and excluded from every cache hash. It qualifies the #1055 sentence without editing it.
- No code, config or served value changed: OK (§4, §5).
- Ledger §G/§H inferences: OK (§4, "a shared visit or EA alone does not establish the day"). Each is labelled aggregate or rejected, and none enters `interview_date`.
- Review round 1 (§N): every corrected figure was recomputed in this task's own scripts (`w3cal2.py`, `served_fx.py`, `w5_recal.py`), except where attributed: the ESS4 loan comparison is the review's, not reproduced, and "22 household-cover households, 2 dated, not in served `food_expenditures`" is a subtraction (4,959 - 4,937; 1,474 - 1,472) that the review counted directly. All recomputed figures agree with the review where it reports one.
