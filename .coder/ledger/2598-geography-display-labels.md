# Prior-art ledger for the Region and District spellings in GH #2598–2601 and #2604

Search tier used was ripgrep and Git history. GitNexus was unavailable.
References below use development at `2b12346ce6` and inherit [STANDING.md](STANDING.md).

## §1 Task

Display exact, survey-attested names in five countries through the existing
country mapping tables. Preserve each wave's areas, keys, coding and blanks.

## §2 Existing machinery

| Reuse | Evidence |
|---|---|
| Named tables in `_/categorical_mapping.org` | GH #971 and `tests/test_burkina_faso_district_labels.py` establish the exact-spelling pattern. |
| Post-read labels and market lookup | `lsms_library/country.py:4920–5007,5766–5930,6417–6425` and `tests/test_categorical_mapping_resolution.py`. |
| Geography used for valuation | `Country._valuation_geo` in `country.py:5152` and `median_price_valuation` in `transformations.py:12062`. The default groups within wave. Explicit cross-wave pooling can now combine the paired names. |

## §3 Definitions in force

See STANDING §3 and `lsms_library/data_info.yml:115,734–749,958–983` for
cluster geography, household residence and the `(t, v)` grain. The maintainer
approved the five display conventions below. None establishes continuity of
boundaries or a cross-wave numeric code.

## §4 Country evidence and invariants

All paths below are relative to `lsms_library/countries/`.

| Issue | Scope and limits |
|---|---|
| #2598 | Iraq's 2006–07 `xgov` and 2012 `governorate` have 17 same-code pairs differing only by case. Use 2012 uppercase. Leave `mosul` and `NAINAWA` distinct. The replacement discussion in `Iraq/_/CONTENTS.org:209–215` does not equate them. |
| #2599 | Tajikistan's 1999 code lookup is wave-local. Change six spellings by case. Keep `sogdian` distinct from `Sogd`. The 2007 design in `Tajikistan/_/CONTENTS.org:253,314` uses both “RRS” and “RRP”. Keep both. The coverage gap in #1441 is independent. |
| #2600 | Serbia and Montenegro's regional code and five companion categories agree. The #805 note in `Serbia and Montenegro/_/CONTENTS.org:365–373` gives “Šumadija and Pomoravlje” for both rounds. The 2003 file uses `i`. Use the 2002 conjunction. The separately sourced strata already use `and` (#1577). |
| #2601 | `India/_/CONTENTS.org:125–132` gives the survey-era names Jehanabad, Allahabad and Gorakhpur. Expand only their clipped eight-character labels. Leave Vaishali intact and the village linkage question in #2045 open. |
| #2604 | Use the uppercase side of 107 observed Uganda case pairs. The former “141 names even with case folded” in `Uganda/_/CONTENTS.org:758–768` includes a numeric code. Preserve codes and blanks, the household-first market rule (#1441) and the parish/EA distinction (#689). Do not activate the plural `districts` table. |

## §5 Reuse decision

Add 134 one-way pairs to the five country configurations. The source readers
and cluster selection stay unchanged. The Org inputs affect each country's
build hashes (`country.py:2475–2543,6910`), including unrelated tables.

## §6 Open questions

No remaining display decision. The unresolved pairs in §4 stay separate.

## Phase 3 verification

The five mappings are OK against §§2–5. Comparing the public Country and
Feature tables with the original output after only the specified substitutions
preserved row order, all other values and within-wave group membership.
The resulting pooled counts for Iraq, Tajikistan, Serbia and Montenegro and
India are 19, 7, 6 and 25. Uganda has 140 distinct nonnumeric sample names
and 138 nonnumeric cluster names. The new regressions cover the real
wave, market and pooled behavior as well as source-free lookup controls.
