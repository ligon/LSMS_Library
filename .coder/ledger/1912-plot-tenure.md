# Prior-art ledger: GH #1912 plot tenure

Inherits STANDING.md and the plot_features schema. Search: git, ripgrep,
checksum-verified DVC metadata, and the survey questionnaires. Base includes
the Cambodia questionnaire correction in PR #1914.

## 1. Task
Resolve the five known-unharmonized plot_features cells. Preserve plot keys,
recorded responses, and the distinction between the household's tenure and
the legal regime of the land.

## 2. Evidence and existing machinery

- Kosovo 2000 OPLAND.dta s8a_q09 labels 6,419 owned, 26 rented and 24 borrowed
  plots, with 8 blank landless entries excluded by the existing plot builder.
  s8a_q12 records the form of rent payment for 50 rented/borrowed plots.
  See World Bank catalog 77, household questionnaire, agriculture A1.
- Tajikistan 2007 r1m12a1.dta m12a1q9 records five legal-title documents or
  responses. Codes and labels match the TLSS 2007 household questionnaire,
  Module 12 A1 Q9 (World Bank catalog 72, PDF p. 68). Existing plot identity
  prefixes the separately numbered subsections; see its CONTENTS.org.
- Timor-Leste 2007-08 plot.dta q09a06 combines household statuses with land
  types. The TLSLS-2 questionnaire Section 9 Part A Q6 (catalog 78) and
  all seven Stata labels agree. 5,099 part owners, 874 owners, 38 rented
  in, 3 rented out, 52 other, 127 public land, and 115 private land.
- Cambodia catalog 4045 questionnaire p. 21. hh_sec_8.dta s08q04 asks for
  the regime and s08q05 asks how the parcel was acquired. The released
  s08q05 labels add code 9, free borrowing (93 plots), absent from the PDF
  answer list. The release labels govern the decoded question.
- Albania 2002 mca1_q12, 2005 p1a_q11a and 2012 M17_Q06 label title evidence,
  separately from mca1_q11, p1a_q9a and M17_Q04 acquisition. The existing
  registered Tenure mapping uses the Albanian privatization response
  `privatised`, a category this change makes explicit in the schema.

## 3. Definitions and 4. Invariants

Canonical Tenure describes the relation to the household, and TenureSystem
describes a legal or customary regime. See the global data_info.yml.
Register country-specific values in that vocabulary when they describe
the same underlying concept. Keep documents, acquisition, and rental
payment in their own fields. An explicit none response stays an answer.
A missing or unasked status stays missing. Preserve source grain, area and
units. Never use the survey's acquisition route as proof of title.

## 5. Reuse
Extend plot_features' existing per-country producers and declared
spellings; keep the registry's check strict. Reuse the existing YAML
mapping path for separate fields derived from the same question where
the instrument uses a mixed vocabulary.

## 6. Scope
The optional records carry the survey's parcel and plot information.
No general land contract table or change to agricultural plot identity.

## Verification

Private cold builds on the baseline and candidate used 32 checksum-verified
DVC providers per root, with network access disabled. Country cold and warm
results match, and the five-country Feature result contains 39,878 unique
plot keys. Plot keys and all non-tenure columns (including area, units,
and irrigation where observed) are exactly equal to the baseline.

| Country | plots | verification |
|---|---:|---|
| Albania | 20,176 | 12,358 privatised; 16,013 documentary answers |
| Cambodia | 2,951 | all 2,951 acquisition/regime answers; 74 rented in, 93 borrowed |
| Kosovo | 6,469 | all ownership/status answers; all 50 rental-payment answers |
| Tajikistan | 3,974 | all 3,683 documentary answers and all tenure-prefixed keys |
| Timor-Leste | 6,308 | all 5,099 part-owners and all 242 public/private land answers |

All five pass the spelling check. The five scope-specific xfails have
therefore been retired from the cached-table sanity suite.
