# GH #1742 in-memory recovery on an opaque Tanzania shock Country hit

## 1. Task

An already-published current mixed Country file can retain opaque
modern legacy rows and R3-only column fill after current local
Tanzania data returns. Repair only an ordinary covered modern subset.

## 2. Existing machinery

Git and rg. `Country._read_l2_country_cache`'s same-descriptor gate
establishes key, coverage and ordinary receipts. The reviewed Wave
owner and local-only `get_dataframe` are in
`1742-local-opaque-tanzania-shocks.md`. Reuse Country ID walks, index
normalization, concat and finalization from `_aggregate_wave_data`.
Check the live `_read_materialize_stage_map`, not just its memo.

## 3. Definitions

Keep `STANDING.md`, `CLAUDE.md` and Tanzania `_/CONTENTS.org` conventions.
The pooled R3 third response is real, not a modern position. UPHI is a
back-cast panel line, not `r_hhid`. No new #114 or recall policy.

## 4. Invariants

Leave both cache tiers untouched. Only requested modern stock inputs
are admitted locally, all or none, with no sibling or alternate
assembly. A stage, override or unavailable local source keeps the
incumbent; real parse failures propagate. For an all-empty request
cold can fall through to Make, so answer-only recovery declines. Fully
proved requests stay raw-free and no membership comes from nullness.

## 5. Reuse

Keep same-open facts in the read gate, and all new rows and authority
in the builder. Reuse the guarded local descriptor, stock Wave and
Country normalizer. No new persistent receipt or file. If the input
later disappears, the existing row-only fallback is still available.

## 6. Scope

Tanzania `shocks` 2019-20/2020-21, alone or together in a covered strict
subset of that opened file. Not general opaque artefact repair, mixed
old/modern requests, broad legacy migration or native verification.

Independent review found that individually decodable footer receipts can
still contradict each other or the same opened frame on an unrequested
covered visit. Retain the existing incumbent in those cases. Reuse the
ordinary projector's disjoint coverage check, then check global column
presence and wave labels only on the still-opaque recovery path with claims.
A legitimate sibling receipt does not prevent selected local recovery.
