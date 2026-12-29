# Prior-Art Ledger — GH #2351: Nigeria `plot_inputs` serves every seed line

> Per-task ledger. Inherits `STANDING.md` §0; cites `CLAUDE.md`,
> `lsms_library/data_info.yml` and `Nigeria/_/CONTENTS.org`.

**Search tier used:** ripgrep and git. GitNexus was not available (no `npx`).

## §1 Task, restated

`Country('Nigeria').plot_inputs()` was indexed `(t, i, plot_id, input, crop)`.
`crop` is a `harmonize_food` label, and several survey crop codes share one
label. `assemble_plot_inputs` kept the first seed line of each key and dropped
the rest silently. Maintainer ruling: serve every source line, with `input_obs`
telling repeats apart. No other served value may change.

## §2 Existing machinery

| symbol | path | what it does | decision |
|---|---|---|---|
| `_crop_line_observations` | `Nigeria/_/nigeria.py` | names a crop roster line for `crop_production` (#1433) | reused, not edited |
| `seed_rows_for_wave`, `assemble_plot_inputs` | `Nigeria/_/nigeria.py` | build the seed rows and the table | extended |
| `CROP_OBS_NA` (`unresolved_observation`) | `Nigeria/_/nigeria.py`, `data_info.yml` | sentinel for a missing level | reused |
| `input_obs` | `data_info.yml`, `index_info` | the canonical level, already registered | reused |
| `seed_kg` | `transformations.py` | sums a plot's seed lines | logic unchanged, docstring figures corrected |

Callers of the two edited functions, by `rg`: `Nigeria/_/plot_inputs.py` and the
tests only.

## §3 Definitions in force

- `input_obs` is the source input row or the sentinel: `data_info.yml`.
- A copy is dropped only when it equals another record in EVERY raw column:
  Malawi and Ethiopia 2013-14 (their `CONTENTS.org`). Lines with their own line
  id are served: Ethiopia 2018-19 and 2021-22, and Nigeria `crop_production`.
- "Seed used, amount unknown" lines stay (39); the 892 no/no rows of 2015Q3
  stay: rulings of 2026-12-23, `Nigeria/_/CONTENTS.org`.

## §4 Invariants

- `cropid` is never blank and never repeats within a plot in W1-W3. `cropcode`
  never repeats within a plot in W4/W5, which have no line number.
- `cropid` is NOT a key between planting and harvest: 352 / 108 / 58 pairs that
  share a plot and a `cropid` name different crop codes.
- No file repeats a record in every column (0 in all 13).
- A build that cannot name a line, or names two alike, raises.

## §5 Reuse decision

| quantity | decision | reason |
|---|---|---|
| line name | reuse `_crop_line_observations` | same roster design and vocabulary as `crop_production` |
| W1-W3 token | `reported:crop_id:<cropid>` | the crop code repeats on 26 dropped W1 lines, 7 in W2 and 4 in W3 |
| W4/W5 token | `reported:crop_code:<code>` | no line number in the file; the code is unique on a plot |
| non-seed rows | sentinel | one row per plot in every file |
| the 14 repeats | served | each has its own line id; none is a copy in every column |

## §6 Questions, answered (maintainer, 2026-12-23)

1. The 14 repeated seed lines: keep all of them, as built.
2. 2012-13 purchased fertilizer, read from the wrong columns: GH #2373, a separate PR.
3. Crop code 9996 (2023-24, 14 lines), "other (specify)": GH #2374, not here.
4. Seven more 2015Q3 "no seed used, none bought" rows are served. This follows the
   2026-12-23 ruling that such rows stay (892 then, 899 now).

---
### Phase 3 — verification

- `seed_rows_for_wave(line=)` — OK (anchored on §2): names each line with the existing helper.
- `assemble_plot_inputs` — OK (anchored on §4): the keep-first step is now a refusal.
- `plot_inputs.py`, `data_scheme.yml` — OK (anchored on §3): the canonical level name.
- `seed_kg` docstring — OK: moves no hash (0 of 476, 0 of 2,018, 0 of 46).

**Evidence** (base `c4b83391a`; cold, private data roots; scripts in the evidence folder):

| check | result |
|---|---|
| rows | 92,878 -> 93,666; the 788 new rows are all `Seed` |
| the 92,878 | unchanged in every column and in order |
| cold against a fresh-process warm read | equal |
| the other 23 Nigeria tables | frame-equal |
| `Feature('plot_inputs')` with Malawi, Tanzania, Uganda | those three frame-equal; Nigeria +788; index unique |
| `seed_kg` | 4,885 -> 4,889 plots; 1,377,985 -> 1,381,949 kg |
| `nitrogen_kg`, `fertilizer_rate` | unchanged |
| hashes | 21 of 476 country, 210 of 2,018 wave, Nigeria only; 0 of 46 build fingerprints |
| positive control | 476 of 476, 2,000 of 2,018, 46 of 46 |
| mutants | 8 of 8 killed |
| Nigeria test files, with data | 1,665 passed, 3 declared skips; 2 failures, both passing on the re-run (a test that read labels outside a wave folder, fixed; `make` found no `python` on the shell's path) |
| unit tier, credentials hidden | 22,497 passed, 7,165 skipped, 4 xfailed; 10 failures from the same missing `python`, all passing on the re-run |
| trial merges | clean: development `490f2beb8`, the #2352 branch, the demand-labels branch, the framework branch |
| merged with those branches | `plot_inputs` equal; `labels='Demand'` and `'Aggregate'` keep every row, a unique index and the total |

**Mutants:** keep-first restored; crop code used for `cropid`; level missing from the
scheme; row position as the name; one repeat selected; a blank line id turned into
the sentinel; identical lines dropped; the `line` argument ignored.

## Draft issue: Nigeria 2012-13 purchased fertilizer is read from the wrong columns

`Nigeria/_/plot_inputs.py` reads the purchase block of `sect11d_plantingw2.dta` one
question too early. It uses `s11dq14` (the supplier's institution) as the fertilizer
type and `s11dq15` (the type) as the quantity. By the file's own labels the type is
`s11dq15` and the kilograms are `s11dq16`: 2,014 positive amounts, median 100, of
which 1,373 are NPK and 562 urea. The second source is misread too:
`s11dq25a` (which household member paid) and `s11dq26` (the second institution) are
read, but `s11dq27` and `s11dq28` hold the type and quantity (58 amounts). The institution code does not match a fertilizer name, so the rows are
dropped without a warning. 2012Q3 serves 155 NPK and 46 urea rows, against 1,358 and
679 in 2010Q3. `nitrogen_kg` covers 141 plots in 2012Q3 against 1,985.

## Draft PR body

Addresses #2351.

`Country('Nigeria').plot_inputs()` now serves every seed line. It used to keep one line
per plot and crop label and drop the rest without a warning. Several survey crop codes
share one label (five kinds of yam are all `Yam--roots`), so 788 lines that record
something were lost.

**What changes**

- The index gains `input_obs`: `(t, i, plot_id, input, crop, input_obs)`. For seed it is
  the roster's line number in the first three waves and the crop code in the last two.
  Other inputs carry `unresolved_observation`.
- 788 seed rows come back, 737 of them yams: 215, 152, 126, 184 and 111 by wave. The
  table goes from 92,878 to 93,666 rows. The rows already served do not change.
- `seed_kg` gains 4 plots and 3,964 kg (+0.29%), in 2010 and 2012 only. Later waves
  record their yams in tubers or pieces, which have no kilogram factor.
- The build stops if a seed line has no line id, or if two lines share a key.
- The `seed_kg` docstring and guide had out-of-date counts; they are corrected.

**Breaking:** code that indexes Nigeria's `plot_inputs` by the old five levels must allow
for the sixth. To get one row per plot and crop, sum over `input_obs` within one unit.

**Rulings (maintainer, 2026-12-23)**

- Fourteen of the 788 repeat the served line's crop code and every served value. Each has
  its own line number and none is a copy in every column, so all are served.
- Seven more 2015 rows say "no seed used, none bought", like the 892 already ruled to
  stay. They are served, so there are now 899.

Not fixed here: purchased fertilizer in 2012-13 is read from the wrong columns (#2373),
and 14 lines of crop code 9996 in 2023-24 have no crop label (#2374).

Only Nigeria's caches rebuild. Tests: `tests/test_gh2351_nigeria_seed_lines.py`; details
in `.coder/ledger/2351-nigeria-seed-lines.md`.

🤖 Generated with [Claude Code](https://claude.com/claude-code)
