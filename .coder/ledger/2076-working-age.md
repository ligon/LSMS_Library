# Prior-art ledger for #2076 · 2014–15 working age · 2026-12-16

**Search tier used** — git + ripgrep, [STANDING.md](STANDING.md), the
country notes and the World Bank v2 construction code cited below.

## §1 Task, restated

Use the declared nonresponse codes in Mali EAC-I `s01q04a` and Niger
ECVMA2 `MS01Q06A` when the two wave scripts construct
`people_last7days.working_age`. Preserve actual activities, hours, industry,
population and keys. Keep the existing threshold of six completed years.

## §2 Existing machinery

| Symbol | Source under lsms_library/countries/ | Role and reuse |
|---|---|---|
| `_num`, `_dummy`, `_act_hrs` | `Mali/2014-15/_/people_last7days.py` | Read numeric survey codes. Hours use activity responses. Extend only the age expression. |
| `people_last7days_finalize` | `Mali/_/mali.py:2264–2299` | Nullable boolean maxima and hour sums with min_count=1. Reuse the finalizer from the #1287 checkpoint. |
| `Age` | `Mali/_/mali.py:74–83` | Decoded roster labels give missing for NSP and Manquant and 95 for the top category. The labor input uses numeric codes. |
| `_num`, `_job_hours` | `Niger/2014-15/_/people_last7days.py` | Keep the #877 annual-average hours and use only known ages under six for the hours mask. |
| `_num_no_declared_missing`, `_finish_people_last7days` | `Niger/_/niger.py:2016–2077` | The validated hours helper covers Manquant, omits NSP, and reads the labor file's labels. Reuse the nullable boolean finalizer. See `test_niger_labor_hours.py`. |

## §3 Definitions and conventions in force

- `Mali/_/data_scheme.yml:526` specifies “nullable bool” and the age ≥ 6
  floor. `Niger/_/CONTENTS.org` (#1927) distinguishes that age flag from
  Section 4A eligibility. See also the #877 hours definitions and the Mali
  #1287 note on annual-average hours and missing activity answers.
- The two 2014–15 age fields label 98 as NSP, 99 as Manquant and 95 as
  “95 ans & plus” (#2076). Only the last indicates a known minimum age.
- Per `AGENTS.md`, “Other harmonisations of the same raw files” are
  “points of comparison, never canonical”. The World Bank v2
  `MLI_EACI1.do:1401–1402` and `NER_ECVMA2.do:1362` set 98 and 99
  missing for individual age. Their labor blocks reload the source and
  test the raw numbers against six at lines 1446 and 1404 respectively.
  Retain the published age definition and the threshold.

## §4 Invariants and assumptions

- Keep Mali's wave-specific EAC-I key (#1494), Niger's EXTENSION (#679),
  the panel walk and the existing sample join. See the country notes and
  `tests/test_niger_2014_15_extension_key.py`.
- Preserve the 3,908 empty Niger roster slots and their previous False
  flag. They have no activity responses. Leave the 2017 Mali missing age
  and other waves alone. Use no birth-year imputation.
- Apply the existing script and country cache rules in [STANDING.md](STANDING.md)
  and `country.py` (`Wave._input_hash`, `Country._table_cache_hash`,
  `_evict_hashless_wave_caches`).

## §5 Reuse decision

Use field-local nullable numeric ages for the two comparisons in §2.
Keep the shared hours helpers, dummy recodes and finalizers intact. Add
source-free examples through both original wave scripts, including positive
hours with unknown age, and verify the native records separately.

## §6 Open questions for the human

None. A birth-year fallback would be a separate change in the age definition.

### Phase 3 — verification

- Mali's `working_age` — OK (§§2–4). The numeric field uses the two
  declared missing codes and the existing nullable boolean finalizer.
- Niger's `working_age`, `blank_age` and `below_six` — OK (§§3–4).
  The blank-slot and hours policies are explicit. Neither response code
  can satisfy the threshold or erase a reported schedule.
- `test_working_age_and_hours` — OK (§§2–5). Both wave scripts failed
  on the synthetic missing-age masks before the change and pass after it.
  The test checks original value labels, numeric codes and a split-off.
- Country notes — OK (§3). Document the different individual and labor
  rules in each construction script and the decision on reported ages.

### Measured upgrade and remaining exposure

In 256,540 published rows, 73 Mali and three Niger flags change from
true to missing. All other fields match, including 38 records with
positive hours among those 76 people. The 3,908 Niger slots with a
blank age and no activity answers keep their previous false flag.
The 19 existing Mali records above 168 hours are tracked in #2081.

Cold, warm and ordinary Country upgrades agree, including subsequent
Wave reads. A direct Wave call made first can reuse an older script
parquet without an input hash (#2079). In an upgraded data directory,
call `Country(name).people_last7days()` before direct Wave inspection
to rebuild those outputs. Both affected 2014–15 folders and the
corresponding country caches have new fingerprints. The other 123
tested wave fingerprints remain unchanged.
