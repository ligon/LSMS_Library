# Kazakhstan 1996 household oblast (#2612)

## §1 Task

Read the recorded household oblast into `sample.Region` and preserve the
existing projection of `cluster_features`. The survey records both a location
and an oblast on each person’s sampling line. Keep the household’s own
answer when attaching a Region market.

## §2 Prior art

Git and ripgrep at `11b02eb7ae`, with [STANDING](STANDING.md) §§2–4.
Paths below are relative to `lsms_library` except for tests.

| Existing path | Role | Checks |
|---|---|---|
| `countries/Kazakhstan/1996/_/data_info.yml:76–101` | The two tables use `KZ96SMP_PUF.dta`. The cluster declaration already reads `oblast`. | `test_sample.py` and the source check in this change |
| `country.py:3813,16140` | Project to `(t, v)`, report disagreements and select a most-complete observed row with ties in input order. | `test_gh323_grain_contract.py`, `test_gh871_most_complete_row.py` |
| `country.py:5017,5267,5439–5497` | Join `v` and prefer the household’s market label, falling back to a cluster for blanks. Cluster-grain markets retain `v`. | `test_gh819_vjoin_order.py`, `test_gh1440_cold_market_loader.py`, `test_gh1909_market_cluster_grain.py` |
| `transformations.py:5819` | `legacy_locality` also prefers `sample.Region`. | `test_locality_deprecation.py` |
| `local_tools.py:2419,4798` | Read sources and format identifiers. `KZ96INF_PUF.dta` is already used by the roster. | `test_gh2383_kazakhstan_relationship.py` |

The earlier #323 branch at `fc1e946e71` considered aggregation. Its rule
never landed. This task does not require choosing a different cluster row.

## §3 Meanings

The index and join defaults follow [STANDING](STANDING.md) §3 and
`lsms_library/data_info.yml` (`Join v from sample`, `sample` and
`cluster_features`).

See the country’s `_/CONTENTS.org` sections on community coverage, the
sample design and weights. `rn` identifies a household, `respond` a released
line and `loc_nr` the library’s cluster. The planned 200 PSUs and the 135
observed locations measure different things. The large-city selection
list gives no authority to expand the oblast labels. `Rural` groups small
towns with urban locations. `_/sampling.yml` records the absence of served
strata (#1577).

## §4 Invariants

Apply [STANDING](STANDING.md) §4 and `CLAUDE.md` (Cache Behavior).
Preserve both conflicts and the #323 audit. The earlier [Site 2
account](323-site2.md) counted person records as households. One location
has nine households in one oblast and one in another. A different location
has 50 urban households and one rural household. No change to keys,
reported settlements, roster relationships, absent weights or strata.
Check all 7,224 released lines against both files and all 1,996 households
using Country and Feature. Only one household changes Region market.

## §5 Reuse

Extend the single-file sample declaration and schema. Reuse the existing
decoded oblast, identifier handling, market precedence and sample join.
No new extraction function, vote, spelling alias or crosswalk is needed.

## §6 Decisions

The maintainer selected the recorded household oblast on 29 December
2026, keeping the cluster and settlement answers. No naming decision is
needed for the short labels.

### Phase 3 — verification

- `sample.Region` — OK (§§2–5). Both released files agree on all 7,224
  person records. The two new tests fail on the old declaration and
  market route in `tests/test_gh2612_kazakhstan_oblast.py`.
- `sampling.yml` — OK (§§3–4). The locator lists the additional field.
  The served-strata classification stays absent.
- `CONTENTS.org` — OK (§§3–4). Documents both levels of observation and
  the existing cluster projection.
