# Prior-Art Ledger - Malawi: distance from the 2010 location

Issue 2291. Base `e73e1dfe1`, 2026-12-23. Design: `SkunkWorks/household_geovariables.org`,
rulings 21 and 24 of 2026-12-23; column names also from the issue 2290 ledger
(`sweep/tanzania-residence-2290-20261222`, `19246c37d`).

**Search tier used:** ripgrep + git floor (GitNexus not used).

## §1 Task, restated

Serve each panel household's distance from its 2010 location as a band, for 2013-14,
2016-17 and 2019-20, at household grain. No other served value changes.

## §2 Existing machinery

| symbol | path | decision |
|---|---|---|
| `ihps_baseline_status`, `IHPS_STAYER_KM` | `Malawi/_/malawi.py` | not edited; a test holds the two 1 km lines together |
| `ihs_component`, `ihps_component` | `Malawi/_/malawi_sample_component.py` | reused: they say which file a row came from |
| `_leaf.load_callable` | `lsms_library/_formatting_leaf.py` | binds the hook, as for rainfall |
| the derivation registry | `lsms_library/derivations.py` | the band is a construction, so it has a key; the kilometres are its inputs |

## §3 Country notes in force

- A mover keeps its 2010 area's `v` (2026-12-11), so the fact is per household.
- The two-file `file:` list turns a misspelled variable into a blank column (GH #1260).
- Added: "Distance from the 2010 location".

## §4 Decisions

- **Table and columns as ruled**: `household_residence`, `(t, i)`, no `v`; `Arm`,
  `BaselineWave`, `BaselineDistance`. `ResidenceStatus` and `ResidenceBasis` are not
  filled for Malawi (decision 1(a) of the design), and are left for Tanzania to register.
- **2019-20 has its own two labels.** Its field is 0 or at least 5 km. The ruling's three
  bands would call 362 households "at most 1 km" that the previous cover puts 1 to 5 km
  away. Confirmed by the maintainer on 2026-12-24; `BANDS` is the one place to change.
- **A limit belongs to the nearer band**, as in `ihps_baseline_status`.
- **A changed cover stops the build**: the distance blank for every panel household or
  absent, a distance on a cross-section household, an id shape that does not match its file,
  a negative distance, or a 2019-20 value between 0 and 5 km.
- **2024-25 is not served** (not asked for; 815 of 2,763 blank).

## §5 Measured

Whole-country cold builds of Malawi, base `e73e1dfe1` against `94ed071d7`.

- 27 tables, 7,898,270 rows: frame-equal, with the same `attrs` and warning kinds. They
  include `sample` (keys and weights) and `cluster_features` (coordinates, issue 1260).
- New: 33,567 rows, 4,000 / 14,955 / 14,612; 9,682 carry the key. Its only warnings are the
  "Issue with categorical mapping" ones that other tables reading these covers give.
- Hashes moved: 29 of 583 country tables and 174 of 2,458 wave tables, all Malawi's.
- Nine changes to the rule or the wiring, and unbinding the hook, each fail a test. With the
  distance misspelled in 2019-20, `Country('Malawi').household_residence()` raises.

2019-20, the 2,136 households recorded at 0 km, by what the 2016-17 cover says:

| since 2016 | 2016-17 distance | households |
|---|---|---|
| not moved | at most 1 km | 1,631 |
| not moved | over 1 to 5 km | 362 |
| not moved | over 5 km | 72 |
| moved | any | 71 |

## §6 Draft for the issue, about 2024-25

> The 2024-25 panel cover also has the distance from the 2010 location, again as 0 or at
> least 5 km, but it is blank for 815 of 2,763 households. It is not served; someone would
> first have to find out who the blanks are.
