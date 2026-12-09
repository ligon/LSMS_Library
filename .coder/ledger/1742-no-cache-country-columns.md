# GH #1742 ordinary no-cache publisher provenance

## 1. Task

Prevent a wide ordinary Country build with `LSMS_NO_CACHE=1` from losing
producer-backed schema that the same stock YAML actually emitted. Tanzania
`shocks` proves the observed issue: a mixed pooled R3 and modern 2019-20
build publishes a current key, but the next ordinary modern-only read
inherits pooled R3's null-filled `HowCoped2`. The modern source has two
strategies. No new declared columns, recall, or data transformations.

## 2. Existing machinery

Git and `rg` grounding. See `1742-yaml-wave-emission-reuse.md` for
same-decoder Wave proof, `1742-ordinary-structural-absence.md` for
absence, and `1742-stock-cluster-empty.md` for real typed zero emissions.
`Wave.grab_data` bookends YAML producer keys before writing; its
existing `_with_origin` private relay and `_aggregate_wave_data`'s
`build_wave` / ordered normalization already observe actual frames.
`load_dataframe_with_dvc`'s `ordinary_publication_hash` is the separate
Country key guard. `finish_ordinary_waves` already checks build drops,
stage custody and structural ownership before writing receipt fields.
`_read_materialize_stage_map` is the existing fresh stage inventory.
See `test_gh1831_yaml_wave_generation.py`, `test_gh1742_*`, and
`test_gh1834_tanzania_coping_slots.py`.

## 3. Definitions

No-cache still writes the requested ordinary Country artifact while
bypassing managed Wave and Country reads and YAML Wave writes. Follow
`STANDING.md`, `CLAUDE.md` cache behavior and `lsms_library/data_info.yml`.
An unproved current key carries rows/coverage, not producer columns.

## 4. Invariants

Keep standalone no-cache Wave, hashless Wave trust-once, strict Make,
degraded and stage semantics separate. No new membership from an opaque
or replaced getter. No structural claim without the existing absence
proof. Opening/closing Wave key must agree for a new direct receipt;
when that extra observation is unavailable, retain row-only behavior.
Existing Country generation guards remain authoritative. No warm source
repair, cache restamp, or change to publication mode or requested waves.

## 5. Reuse

Extend the actual ordinary Country writer with a narrow no-cache
observation scope and existing receipt markers and validators. No new
footer format or post-read schema guessing. Keep food's independent
positive empty receipt separate. Expect normal fingerprint effects because
`Wave.grab_data` and the ordinary Country build closure are build code.

## 6. Limit

A public Wave legacy restamp can still produce a current-key artifact with
no same-descriptor receipt. Recovery for existing opaque artifacts is not
part of this change and cannot infer a schema from nullness or from a key.
