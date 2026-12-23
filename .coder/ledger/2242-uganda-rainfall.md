# Prior-Art Ledger - Uganda household rainfall and released-point facts

Issues 2242, 2240 and the Uganda part of 2236. Base `29b828c5a`, 2026-12-23.
Design: `SkunkWorks/household_geovariables.org` (its ledger:
`household-geovariables-design-20261222.md`). Rulings 21, 22, 25, 26 of 2026-12-23.

**Search tier used:** ripgrep + git floor (GitNexus not used).

## §1 Task, restated

Serve the producer's household rainfall for 2009-10 to 2011-12 and what each
released point was displaced from; serve neither under 2005-06; name the 2005-06
cluster points as coming from 2009-10. No other served value changes.

## §2 Existing machinery

| symbol | path | decision |
|---|---|---|
| `household_geovariables` | `lsms_library/data_info.yml` | extended with two optional columns; Tanzania untouched |
| `consumption.melt_aggregates` | `lsms_library/consumption.py` | pattern reused (wave block + `df_edit` hook + melt), not the function: it drops blank amounts and keys on the producer's name |
| `derive_panel_grappe_gps` | `Burkina_Faso/2021-22/_/mapping.py` | pattern reused for the 2005-06 key |
| `reduce_to_agreed` | `lsms_library/build_transforms.py` | unchanged; the key is stamped after it |

## §3 Country notes in force

`Uganda/_/CONTENTS.org`: 2005-06 has no GPS of its own (GH #161); in 2009-10 `v`
is a coordinate bin for movers and split-offs. Added there: "Household rainfall
and the released points".

## §4 Decisions

- **Period and clock are declared, and a test checks them against the file's
  labels.** `get_dataframe` returns no variable labels, so the hook cannot read
  them; `test_period_clock_and_search_are_what_the_labels_say` does.
- **The melt is a library module** (`lsms_library/household_rainfall.py`), since
  Malawi and Ethiopia follow. It is build code: an edit rebuilds each country
  whose module imports it, today Uganda.
- **Refusals** (`HouseholdRainfallError`, `GeovariablesError`) subclass
  `Exception`, so none reads as a failed build.
- `nogps` and `source` must agree on every row, else the build refuses.
- **`StartDekad` is a float**, checked to lie in 1-36. Uganda's and Ethiopia's are
  whole; most average starts in Malawi 2010-11 and Tanzania 2010-11 and 2012-13
  are not, and a canonical `int` would round them on every read.
- Tests on released files go through `tests/released_data.py`: a bool or a plain
  count before each assert, the id sets compared before any row is selected by id,
  and any other error replaced by its type and line. §5 says what was tried.

## §5 Measured

This tree against development `29b828c5a`, cold builds in private data roots. The
base frames were built at `23ac02291`; what development added since is
`lsms_library/metrology/`, its docs and its tests.

- 28 existing Uganda tables frame-equal, `attrs` and warnings included.
  `cluster_features`: every value equal; `Derivation` gains the new key on 251
  rows, all 2005-06.
- New: `household_rainfall` 16,326 / 14,794 / 15,404 = 46,524 rows;
  `household_geovariables` 2,975 / 2,716 / 2,850 = 8,541 rows. Neither warns.
- Every household in the three files is served, before and after id mapping, and
  every one is in `sample()`.
- Hashes: 32 of 577 country-table (Uganda's 30, and its 2 new tables), 256 of
  2,427 wave, 1 of 48 `build_transforms_fingerprint` (the new table's own), 1 of
  38 framework-import (Uganda). No other country, Tanzania included.
- Tanzania `household_geovariables`: 11,893 rows, frame-equal, `attrs` equal.
  `Feature('household_geovariables')(['Tanzania', 'Uganda'])`: 20,434 rows, the
  sum of the two.
- `tests/fixtures/uganda_baseline.json`: only the content hash of
  `var/cluster_features.parquet` moved; the two new tables are pinned.
- Mutants, each caught: 16 on the hooks and the melt, 6 on the zero, the member
  numbers and the start's type and range, 3 on the size-answer rule of §6. No key
  at all, and the inputs of every cluster, are caught only with the data.
- What the tests on released files print, here and in
  `test_gh2126_uganda_unchanged_carry.py`. Each alteration below was run under
  pytest's default output, `--tb=short` and `--tb=long`; each failed a test, and
  the output was searched for every household id of the files and of `sample()` and
  for every released coordinate to three decimals. None was found. The same search
  finds ids in the previous version of these tests.
  - Rainfall file: one household missing, renamed, or repeated in place of
    another; points as text, in either file; amounts as text that is not a number; values shifted; a
    column missing.
  - Served tables, and the carry's inputs: one row missing, renamed, repeated in
    place of another, or added twice; numbers as such text. Served tables also: a wave
    missing. `plot_features` also: areas shifted, no Farm-level row, no key, one
    carried or one keyed row renamed.
  - Not tried: `--showlocals`, which prints whatever a test holds, and `-vv`.

## §6 The second review of PR 2308 (issue 2126)

A blank size answer is read as a new parcel only on an area above 0 and up to
2,500 acres, or on an answer in a code of the form. On this release that and "any
recorded value" both give 374 unanswered of 1,740 blanks, and `plot_features` is
frame-equal. 179 parcels that grew or shrank carry a location; no blank rests on
location, or on any one of the four answers, alone. The registry and
`CONTENTS.org` say so, and name the 25 older parcels read as new.

## §7 Open

A request for a wave without the table (2005-06, 2013-14 and later) returns no
rows and does not say why; `CONTENTS.org` and `data_scheme.yml` do. Saying it at
the call needs a place for a per-wave reason, which the library does not have.
