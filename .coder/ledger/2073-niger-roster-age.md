# Prior-art ledger for #2073 · Niger ECVMA2 roster age · 2026-12-16

**Search tier used** — git + ripgrep, building on [STANDING.md](STANDING.md).

## §1 Task, restated

Retain the seven `MS01Q06A` responses labelled `95 ans & plus` at the
category's published lower bound in Niger 2014–15 `household_roster.Age`.
Keep native values available and leave nonresponse missing.

## §2 Existing machinery

| Symbol | Source under lsms_library/ | Role | Tests and reuse |
|---|---|---|---|
| `Age` | `countries/Niger/_/niger.py:92` | Numeric cast loses this label. It also formats the wave's asset age. | Keep the shared function intact. |
| `Age` | `countries/Mali/_/mali.py:74–83` | Returns 95 for this same top category and keeps NSP and Manquant missing. | Reuse the convention, with a Niger-specific test. |
| `Wave.column_mapping`, `df_data_grabber` | `country.py:2400`, `local_tools.py:2823` | A field-specific mapping overrides the implicit formatter. | Exercise the real Wave loader with synthetic inputs. |
| `Wave.sources` | `source_access.py:327,366` | Discover the declared column and read its original codes. | Reuse `uses` and `read` from `test_source_access.py`. |
| `i` | `countries/Niger/_/niger.py:19` | Distinguishes extensions. | Reuse unchanged per `test_niger_2014_15_extension_key.py`. |
| `age_intervals`, `roster_to_characteristics` | `transformations.py:618,726` | Half-open age groups and residence filtering. | Reuse unchanged per `test_age_intervals.py` and `test_roster_residence_filter.py`. |

## §3 Definitions and conventions in force

- `data_info.yml:101,496–523` defines person keys and nullable numeric age.
- Niger's `2014-15/_/data_info.yml:82–104` declares the ECVMA2 roster.
  The source labels in #2073 identify 95 as “95 ans & plus”, 98 as “NSP”
  and 99 as “Manquant”. The category cannot resolve a cut above age 95.
- See [STANDING.md §3](STANDING.md) and Niger's `_/CONTENTS.org` entries
  for #679 and `MS01Q19` on split-offs and residence.

## §4 Invariants and assumptions

- Preserve `(GRAPPE, MENAGE, EXTENSION)` and `MS01Q00`, ages 0–94,
  empty cells and both forms of nonresponse. Preserve raw access.
- `MS07Q04` in this wave's assets and the age clocks of other waves
  have separate meanings. See `2014-15/_/data_info.yml:277` and
  `tests/test_gh1045_niger_2018_stated_age.py`.
- Reuse `Wave._input_hash` and `Country._table_cache_hash` at
  `country.py:2190,6137` under the standing cache conventions (§4).

## §5 Reuse decision

Extend only the wave's roster field mapping. Reuse the lower-bound
convention in §2, the existing age groups and the cache read gates.
Check both labelled and numeric reads and the old-cache upgrade.

## §6 Open questions for the human

None. Exact ages of 95 or older remain unobserved.

### Phase 3 — verification

- `household_roster.Age` — OK (§§2–5). The mapping handles the three
  labelled values and both numeric nonresponse codes in this field alone.
  It leaves the source variable declaration and other formatters intact.
- `test_ecvma2_roster_age_lower_bound` — OK (§§2–4). Exercises both
  reader representations, a split-off, a warm read and two age groupings.
- Niger `_/CONTENTS.org`, “2014-15 roster age is top-coded at 95” —
  OK (§§3–4). Records the lower bound, its interpretation for cuts above
  95 and the effect of counting the seven people in existing households.
