# Prior-Art Ledger — #2236, the source of a released cluster location

Search used git and ripgrep. The scoped surveys are Burkina Faso, Ethiopia,
Malawi, Mali, Niger, Nigeria, Tanzania and Uganda.

## §1 Task

Identify the source of the point in `cluster_features` separately from the
survey label, for both Country and Feature. Keep the existing grain and
measurements. The 27 December approval covers the wave metadata in
`SkunkWorks/household_geovariables.org` §“Source wave of released points”.

## §2 Existing machinery

| Existing path | Reuse |
|---|---|
| `sampling.py`, `SamplingRecord.from_config`, `_check_nested`, `_check_vocab`, `_finish` | Extend the controlled record beside `served_strata`, with its own evidence. Use the existing JSON check and nested freezing. |
| `country.py`, `Country.sampling` and `_finalize_result` | The same records travel on reads of every table. |
| `feature.py`, `_ATTRS_CARRIERS` and the wave-slice attach | Reuse the sampling merge and filtered wave membership. |
| `tests/test_sampling.py`, `tests/test_gh1743_sampling_duplicate_keys.py` | Preserve vocabulary, immutability, fallback, duplicate refusal and cache rules. |
| `tests/test_gh2242_uganda_household_rainfall.py` and `tests/test_gh1060_1057_burkina_cluster_features.py` | Reuse the existing row-level marks of cross-wave copies. |

## §3 Definitions

See STANDING §3, `lsms_library/data_info.yml` (`cluster_features`) and each
country's `_/CONTENTS.org`. The record describes the source used for a
released point. A file's survey period, a particular visit, and the day of
measurement are distinct. Cluster identity across waves is already in
`panel`. Household offset basis and residence have separate definitions.

## §4 Invariants

See STANDING §4 and the sampling module's “Placement costs no cache”.
The Uganda 2005–06 and Burkina Faso 2021–22 sources belong to other waves.
The Burkina carry is limited to eligible panel rows. Nigeria reads one file
for both covers of each round pair. Malawi combines cross-sections with
baseline panel areas. Ethiopia's household offsets differ from plot GPS.
Mali and Niger can repeat a point in separate files. Tanzania records
administrative geography without a point in this table. No new coordinates,
row assignments, time inference or sample-design claims.

## §5 Reuse decision

Use the existing optional, self-contained sampling block pattern. No second
carrier, new index, point comparison, new warning or point recovery. An
unrecorded block must remain distinct from a wave known to serve no point.

## §6 Decisions

Preserve the decisions on blank Uganda points and household comparisons in
`SkunkWorks/household_geovariables.org`. Neither is needed to date the source.
