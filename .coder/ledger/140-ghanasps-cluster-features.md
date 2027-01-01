# Prior-art ledger for #140, item 1 — GhanaSPS regional markets

Search used ripgrep and local Git history. This entry inherits [STANDING.md](STANDING.md).

## §1 Task

Expose Region for household markets wherever the GhanaSPS household file
supplies it. Only the baseline supports a Region per enumeration area (EA).
Preserve the middle wave's missing geography and keep the other #140 items open.

## §2 Existing machinery

| Path and symbol | Use | Controls |
|---|---|---|
| `country.py:2713,3474,3567`, `Wave.column_mapping` and `grab_data` | Apply the scalar `2009-10/_/mapping.py:v` formatter to `id3` as in `sample`, then promote it with `final_index`. | #140 source and key parity |
| `country.py:3880`, `Wave.cluster_features` | Audit the projection from households to `(t, v)` and retain one identical observation per EA. | #140, #323 |
| `country.py:4992,5346`, `Country._market_lookup` and `_add_market_index` | Use `sample` on `(i, t)` first, then a lookup on `(t, v)` for gaps. | #1440, #1592, #1909, [#1913](1913-country-market.md) |
| `country.py:_serve_absent_required`, `null_read_audit.py:308–315` | Serve typed blanks. Keep the missing-column warning until evidence supports a specific absence status. | #2281, #2471 |
| `transformations.py:833–945`, `GhanaSPS/_/data_scheme.yml:27–67` | Derive characteristic eligibility from roster age, sex and residence duration. | #140 membership checks |
| `GhanaSPS/*/_/food_acquired.py` | Preserve a household if a source records a nonzero quantity or value. A food household can be missing from the baseline cover. | #140 food keys |
| `tests/_held_checks.py:private_held_check` | Guard synchronous checks and source-reading fixtures at the pytest boundary. Compare scalars inside. | #2810 and invented failures |
| `country.py:5231`, `Country._valuation_geo` | Use cluster geography on the food valuation ladder. | `test_own_production_valuation.py` |
| `country.py:2531,7046,15450`, `_input_hash`, `_own_table_cache_hash`, `_script_wave_key` | Hash whole wave declarations and include the country scheme in country and launch keys. | Compare base and candidate in fresh processes. |

## §3 Definitions and conventions

See `lsms_library/data_info.yml` under `Index Info` and `Columns.cluster_features`
for the cluster index and required Region and Rural strings. See
`CLAUDE.md` under “A Failure Must Not Read as Absence” and “Site I” for
error propagation and reporting missing market labels. The [#1577 ledger](1577-ghanasps-tajikistan-strata.md)
and `GhanaSPS/_/sampling.yml` describe the existing strata.

## §4 Invariants and assumptions

- In `2009-10/Data/key_hhld_info.dta`, `id1` and `urbrur` are complete
  and constant within each of 334 EAs. The seven `loc7` groups differ
  from the ten regions. Preserve the sample key's three-character width.
- `2013-14/_/data_info.yml` reports a missing geography file and an empty
  screener field. The household source `01a_consent.dta` lacks Region.
  None of this establishes whether the instrument asked about Region.
  Keep unmatched food households in 2009–10 and all 2013–14 regional
  markets unlabelled. A missing label alone cannot validate a household key.
- In `2017-18/Data/00_hh_info.dta`, `region` belongs to the household.
  It varies within 215 of 334 EAs. A difference from the baseline EA label
  alone cannot establish a move. See `_/CONTENTS.org` under “What the public
  release strips” and `2017-18/Documentation/LICENSE.org` for vintage limits.

## §5 Reuse decisions

Extend the two wave declarations and country scheme. Reuse the existing
right-anchored EA extraction for later waves and household market join.
Read both Region fields directly. Leave sampling, valuation rules and
the framework unchanged. A failed lookup must preserve its error even
when a requested household column exists but has missing values.

## §6 Open questions

Wave 2 needs a documented, available household geography source. The
terms for the older wave 3 holding remain unresolved. Finer geography,
panel linkage, acquisitions and additional features are outside this work.

### Phase 3 — verification criteria

The feature starts at `cb802818e929a67a44b6066dbd095b03debac177` on
`4790785935d3e3d49409c40fa5fba3d38d57fcf1`. This revision starts from
`29d628f1bf2a8fdfa578421b8f0be40c1c22a549`, which includes the shared
privacy helper from #2817.

- Compare sample keys in both directions against all three covers before
  aligning labels. Check each EA against padded baseline `id3` or the
  later right-anchored `FPrimary[-6:-3]`. Check the 334 baseline cluster
  rows and the independent last-wave code/name lookup.
- Check characteristics against eligible roster households and food
  households against the food sources. Compare markets, missing labels,
  warnings and preserved rows on single, mixed and all-wave calls. Include
  invented substitutions and inspect rendered failures from invented data.
- Run the ordinary and staged #140 suites separately. Exercise the shared
  privacy checks and #1966. The country scheme enters all country cache
  keys. The historical #2071 crop-sales fixture requires #2800 separately.
  No claim about a previous revision's checks or cache counts is carried over.
