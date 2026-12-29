# Kosovo 2000 municipality display (#2602)

## §1 Task

Keep distinct `s0i_q07` answers distinct in `cluster_features.Region` and
Region markets. Two codes in the 2000 household identification file carry
the same eight-byte value label. Preserve all other labels as released.

## §2 Prior art

Git and ripgrep at `11b02eb7ae`. See [STANDING](STANDING.md) §§2–4.
All paths below are in `lsms_library` except the tests.

| Path | Existing behavior | Relevant tests |
|---|---|---|
| `countries/Kosovo/2000/_/data_info.yml:4–15,87–98` | `ID.dta` provides cluster and sample fields. `sample` has its own settlement and weight. | `test_sample.py` |
| `country.py:2657,2814,3294` | `Wave.column_mapping` reads a named Org table for a field. `converted_categoricals: false` requests raw codes for the entire declaration. | `test_gh1230_mapping_composition.py` |
| `local_tools.py:2923,5833` | Apply a dictionary to an input column and read typed Org keys. Guyana 1992 uses a named table for a numeric cover code. | `test_categorical_key_resolver.py` |
| `country.py:3813,16071` | Project household-level cluster input to one observed row per `(t,v)` and report conflicting groups. | `test_gh323_grain_contract.py`, `test_gh871_most_complete_row.py` |
| `country.py:4920,5267` | Form Region markets from the cluster table when the sample lacks Region. | `test_gh1440_cold_market_loader.py`, `test_gh1909_market_cluster_grain.py` |

`54e7ba9e06` introduced the declaration. The separate #323 branch at
`8411c171aa` checked constancy within cluster after decoding. Its proposed
projection would retain the shared text and lose the distinction between
codes. The housing decision in #871 and the #1103 kinship labels are separate.

## §3 Meanings

Follow [STANDING](STANDING.md) §3 and `lsms_library/data_info.yml` for
`sample`, `cluster_features` and the join on `v`. The Kosovo 2000 `ID.dta`
dictionary identifies `s0i_q07` as municipality and `s0i_q09` as settlement.
The repeated label has no verified expansion in the three held
questionnaires. The six community dictionaries checked in #2602 agree
with the released names. See `_/CONTENTS.org` for the twelve analysis
domains, separate Serb frame and weight scope.

## §4 Invariants

Use [STANDING](STANDING.md) §4 and `CLAUDE.md` (Cache Behavior).
Keep 360 unique PSUs, 2,880 household links, the source `psu` in both
routes, settlement answers, normalized weights and absent strata (#1577).
No code conflicts within a PSU. Of 30 dictionary codes, 29 occur. Keep
every distinct released label and separate the 13 and 39 PSUs (104 and
312 households) sharing a label.

## §5 Reuse

Read raw codes once in the cluster declaration. Use a named
`municipality` table in `_/categorical_mapping.org` keyed on `s0i_q07`
before projection. Apply the two released `s0i_q09` values explicitly
because the raw setting also covers Rural. The sample still uses its
existing reader. No new script, second source join or lookup logic.

## §6 Decisions

The maintainer approved appending ` [s0i_q07=…]` only for the repeated
label. The code identifies the source category. It supplies no evidence
for expanding a name or joining municipal boundaries.

### Phase 3 — verification

- `municipality` — OK (§§2–5). Both metadata readers and the library
  agree on every entry. All 30 intended values round-trip through the
  Org parser, including the two qualified labels.
- `cluster_features` — OK (§§3–5). Independent raw and decoded reads agree
  for all households. The previous API gives 28 distinct labels for 29
  observed codes. `tests/test_gh2602_kosovo_municipality.py` checks the
  source dictionary, both public APIs and their markets. Both new tests
  fail on the previous implementation, one on the missing raw-code
  declaration and the other on the merged display.
