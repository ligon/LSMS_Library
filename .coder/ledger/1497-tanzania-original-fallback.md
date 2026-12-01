# Prior-Art Ledger -- GH #1497 ruling: the ORIGINAL household takes the fallback

> Per-task ledger. Inherits `STANDING.md` (§§2-5), `CLAUDE.md` ("Panel ID
> Transitive Chains and the `attrs` Flag", "Cache Behavior") and the diagnosis
> ledger `1497-tanzania-head-tracking.md`, whose measurements this task reuses.

**Search tier used:** ripgrep + git floor (gitnexus not used).
Base: `development` at `44a92158d`.

## §1 Task, restated

Maintainer ruling, 2026-12-01 (issue 1497 comment): when a 2019-20 split
family's former head is absent, or present but no longer head, the canonical
`i` goes to the ORIGINAL (`hh_a10`) frame household instead of the first cover
row. The ruling quotes 20 fallback pair occurrences across 17 families of the
238-pair cohort. The change goes into `Tanzania/_/panel_ids.py` and the
committed `updated_ids.json` / `panel_ids.json` as a reviewed diff;
`tanzania.py` is pinned by the #905 digest and `v` is unaffected (#1441 ruling,
PR #1498). Only the 2019-20 Extended Panel is ruled. The 2020-21 Refresh Panel
fallback is a separate follow-up (issue body, 2026-11-25 whole-family check).

## §2 Existing machinery (this task's area)

| symbol | path:line | what it does | tested? | reuse / extend / new |
|---|---|---|---|---|
| `_map_with_head_tracking` | `Tanzania/_/tanzania.py:100` | split family -> current `HEAD` with `hh_b06 == 1` inherits; else `group.head(1)` (first cover row) | `bench/research/tanzania_1497/test_head_tracking.py` (invented frames) | reuse unchanged (file digest-pinned, `tests/test_gh905_tanzania_signed_sums.py:36`) |
| Phase 2 chaining | `Tanzania/_/panel_ids.py:43-79` | chains each wave's `previous_i` through the previous wave's map; no `update_id` | committed JSON tests below | reuse, wrapped in a function so the new step is importable |
| `_has_sdd_cluster` | `Tanzania/2019-20/_/mapping.py:35` | frame household = nonblank `sdd_cluster` | `tests/test_tanzania_1441_followups.py` (data) | cite only: ORIGINAL is read from `hh_a10` itself |
| `derive_split_off_parent_cluster` | `Tanzania/2019-20/_/mapping.py:43` | the 238-pair `v` cohort (stray `clusterid`, one frame household on `y4_hhid`) | 1441 tests | measurement only; NOT a continuation gate (CONTENTS 1497 entry: continuation is distinct from parent-cluster inheritance) |
| `id_walk`, `_walk_partition` | `lsms_library/local_tools.py:4519`, `:4496` | single-pass rename, exactly once by K-V / V-K classes | `tests/test_id_walk.py` | reuse for the once-only check |
| shipped-map injectivity | `tests/test_panel_id_collisions.py:66` | no two households renamed onto one id | hermetic | reuse |
| crosswalk persistence | `tests/test_panel_ids_persistence.py` | JSON is a committed source; generator writes beside `__file__` | hermetic | keep satisfied |
| `__main__`-guarded generator | `Benin/_/panel_ids.py:249`, `tests/test_benin_panel_ids.py:47` | importable pure functions, reads/writes only under `__main__` | yes | reuse the pattern |
| diagnostic classifier | `bench/research/tanzania_1497/classify.py` | full-key head location, 238-pair accounting | invented controls | reuse definitions; not production |

## §3 Definitions in force

- ORIGINAL household: own SDD cover `hh_a10` label `ORIGINAL HOUSEHOLD`
  ("Is this household an original household or a split-off?",
  `Tanzania/_/derivations.yml:104-106`). Measured here on the released cover:
  858 ORIGINAL, 326 SPLIT-OFF, identical to the nonblank-`sdd_cluster` frame
  flag (0 disagreements).
- Split family: cover rows (after dropping a missing `sdd_hhid`/`y4_hhid`)
  sharing one `y4_hhid` (the helper's `duplicated(previous_id)`).
- Fallback family: a split family in which no household has a roster `HEAD`
  row with `hh_b06 == 1`, which is the helper's own predicate. Since all 989
  NPS4 heads are person 1 (CONTENTS 1497 entry), this is "former head absent,
  or present but not head".
- `updated_ids[wave]`: raw current id -> canonical id, applied once
  (`CLAUDE.md` "Panel ID Transitive Chains").

## §4 Invariants

- `tanzania.py` byte-identical (the #905 digest test).
- 2008-15 and 2020-21 sections of both JSON files are unchanged; only 2019-20 moves.
- No two 2019-20 households share a canonical id; no key is also a target
  (single pass, no chain); no target equals the raw id of a household that keeps it.
- Head-tracked families (current head is previous member 1) keep the helper's choice.
- `v`, strata and weights are read from the household's own cover row, so they are untouched (#1441).
- The generator reads data and writes JSON only under `__main__` (GH #914 writes beside `__file__`).
- Every `.py`/`.json` in `Tanzania/_/` is a `binp:`/`cbinp:` build input
  (`country.py:1647`, `:4946`), so this change moves every Tanzania wave and
  country table fingerprint and no other country's.

## §5 Reuse decision

| quantity | decision | reason |
|---|---|---|
| head-tracking selection | reuse `_map_with_head_tracking` unchanged | pinned; the ruling changes only its fallback |
| fallback override | new function in `panel_ids.py` | the helper does not report which families fell back. The new step re-derives that with the helper's predicate and checks it against the helper's output |
| ORIGINAL flag | read `hh_a10` from the same cover | own instrument variable named by the ruling |
| chaining / JSON format | reuse Phase 2 unchanged | keeps 2008-15 and 2020-21 byte-identical |

## §6 Open questions (none block the ruled cases)

1. Six 2019-20 fallback families have no ORIGINAL household (every member is a
   SPLIT-OFF). The ruling names no target for them; they keep the first-cover-row
   fallback unchanged and are reported for a ruling.
2. Two fallback families with one ORIGINAL household lie outside the 238-pair
   cohort, because their split-offs carry a frame `clusterid`. The rule applies to
   them. In one of them the first row is already ORIGINAL; in the other the link
   moves. The ruling's "20 pairs / 17 families" count did not include it.
3. A family with more than one ORIGINAL household (0 observed) is refused, not resolved.
