# Prior-art ledger for #1577 in GhanaAHIES and EthiopiaRHS

Search used Git and ripgrep. The GhanaAHIES ledger and country notes cover
the panel keys and quarter-specific weights. Paths below are relative to
`lsms_library/` or its named country directories unless otherwise stated.

## §1 Task, restated

Record what `sample().strata` holds in each of 12 GhanaAHIES quarters
and eight EthiopiaRHS rounds. Register the existing GhanaAHIES construction,
mark each household-quarter and provide its original inputs. Preserve
membership, geography, values and both weight columns in both surveys.

## §2 Existing machinery

| Symbol and location | What to reuse | Existing checks |
|---|---|---|
| GhanaAHIES/_/ghanaahies.py:25–68, `wave_folder_map`, `household_keys`, `household_id` | Quarterly waves in year folders, household number within EA | tests/test_sample.py:327 |
| GhanaAHIES/{2022,2023,2024}/_/sample.py, e.g. 2022:43–75 at 6ee5f549a | Reject varying attributes before taking one person line per household-quarter and joining the two geography labels | tests/test_sample.py covers waves. Replay is checked below. |
| EthiopiaRHS/_/ethiopiarhs.py:83,427–477 and 1995/_/mapping.py:66 | Raw village, food-only additions, reviewed renumbering and 2004 presence filter | tests/test_sample.py:323, tests/test_gh1883_ethiopiarhs_food_only_villages.py |
| sampling.py:315–365,1041–1140 | Existing constructed and geographic-proxy records | tests/test_sampling.py, in particular TestServedStrataAgreesWithTheRegistry |
| country.py:4725, derivations.py:780, local_tools.py:2418 | `derivation_inputs`, all waves in a single call via a defaulted wave, Stata codes and labels | tests/test_derivations.py |
| Ethiopia/_/ethiopia.py:6187–6248 | Model for the registry, stamp and original code/label inputs. Its whitespace separator and rural fallback differ from AHIES. | Ethiopia sampling tests |

## §3 Definitions and conventions in force

See STANDING.md §3, `data_info.yml` under `sample.Derivation` (lines 940–945),
`derivations.py` lines 12–34 and the sample skill on served strata. The
#1577 ruling requires “Registry + sampling.yml tag” for a construction.
GhanaAHIES/_/CONTENTS.org under “Sampling design and the =sample= table”
specifies “{region}-{Urban|Rural}”. EthiopiaRHS/_/ethiopiarhs.py:470–476
sets `strata` from `v` directly.

## §4 Invariants and assumptions

STANDING.md §4 applies. GhanaAHIES uses `cluster`, `HholdID`, `quarter`
and preserves the 2023Q3 weight scale. All year scripts build all four
quarters and the wave loader selects one. Keep each source path literal
for the cache. Geography repeats within the household. EthiopiaRHS keeps
all existing food-only members and blank weights, all 1999 records despite
the Round 4 evidence (#2565), and the pooled-file `cons6` filter in 2004.
The classifications describe returned values only.

## §5 Reuse decision

* Extend the three GhanaAHIES scripts and their existing import-safe country
  helper. Name the one common hyphen join and stamp every row. Reuse
  `household_keys`, `person_file`, `assert_quarters` and `get_dataframe` for
  exact inputs by quarter. No previous reader exposed both codes and original
  labels for this annual layout.
* Reuse sampling and derivation loaders without changes. Add country records,
  source checks, documentation and replay tests. Reuse the EthiopiaRHS hook
  unchanged. A site or association code alone is a geographic proxy.

## §6 Open questions for the human

The two classifications were approved on 2026-12-28 UTC. #2565 tracks which
roster could establish round-five membership. This work makes no such choice.

## Phase 3 verification

* **OK (§§2–4)** for `build_sample`, `_sample_households`, `SAMPLE_KEYS`,
  `SAMPLE_GEOGRAPHY` and the three callers. The original scripts and
  the new year parquets agree exactly on all five existing columns and
  household keys for 42,120, 40,253 and 39,298 rows. The original weight
  scale and the normalized API weights agree in all quarters.
* **OK (§§2–5)** for `REGION_LOCALITY_STRATUM`,
  `derive_region_locality_stratum` and `inputs_region_locality_stratum`.
  The join lives in one place. All 121,671 original labels replay. The
  GhanaAHIES regression module tests the quarter filter, conflicting
  person lines and labels and codes read in opposite orders.
* **OK (§§2–5)** for both sampling files and the GhanaAHIES derivation
  record. The registry checks pass. The EthiopiaRHS regression module
  compares the 10,468 returned codes to their source fields, including
  the food-only households, and checks the repeated Round 4 fields.
  Both orders of the two-country sample feature agree on 132,139 rows.
  Only the GhanaAHIES rows carry this key.
