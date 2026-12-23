# Prior-Art Ledger — sweep/cluster-agreement-20261223 (GH #2241)

> Per-task ledger. Inherits `STANDING.md`; cites `CLAUDE.md` rather than copying it.

**Search tier used:** ripgrep+git floor (the GitNexus server is not available here).

**Base:** `23ac02291`.

## §1 Task, restated

Ruling 30 (maintainer, 2026-12-23): a separate read-only helper, not a column of
`cluster_features`.  Per round and cluster it returns the households, those with a
complete coordinate pair, and the distinct pairs.  It returns no coordinate.
Design: `sweep-agw-small-20261222.md` §6 Q2 (a).

## §2 Existing machinery

| symbol | path | what it does | reuse / extend / new |
|--------|------|--------------|----------------------|
| `Wave.grab_data('cluster_features')` | `country.py` | the household rows, before the projection | reuse |
| `_collapse_to_cluster_grain`, `most_complete_row` | `country.py` | select the one household served (GH #871) | not touched |
| `_audit_index_collapse` | `country.py` | counts rows lost in any column; does not single out coordinates or return a per-cluster count | not a substitute |
| `cluster_agreement.py` | new | the counts | new: no function returned them |

Blast radius: a new module with no caller in the package.

## §3 Definitions & conventions in force

- One household's row is served per cluster: `CLAUDE.md`, "Site 2".
- Idiosyncrasies: Ethiopia adds agriculture-cover-only households (GH #1120);
  Nigeria has two rounds per wave, and `ea=0` movers as one-household clusters.

## §4 Invariants

- No build path imports the module.  `framework_imports_fingerprint` folds what a
  country script imports into that country's hashes.  A test scans the package.
- A wave that names no household, or has no coordinates, is refused by name.  A
  count made without them would read as agreement.
- Nothing prints `v`: a Nigerian `moved-` code holds a household id.

## §5 Decisions

| point | chosen | alternative |
|-------|--------|-------------|
| "distinct" | exact equality of both released numbers | a tolerance of a metre: Nigeria 2018Q3 49 instead of 50, 2019Q1 26 instead of 27, no other change in either country |
| a household with no cluster code | in no row; counted per round in `attrs` | a row with a missing `v` |
| a wave that cannot be counted | the call raises and names the waves that can | skip it |
| export | `lsms_library.cluster_agreement`, not `ll.` | a top-level name |

## §6 Open questions for the human

None that blocks.  The table above lists the choices no ruling settled.

---
### Phase 3 — verification

- `cluster_coordinate_agreement`, `count_agreement` — OK (anchored on §1, §3).
- Documented counts, cold private build at `23ac02291` plus this branch.
  Ethiopia: 2+ distinct pairs 0 / 38 / 72 / 0 / 73, mixed 34 / 5 / 0 / 0 / 50,
  clusters with a pair 333/333, 434/434, 432/433, 522/541, 435/438.  Nigeria:
  5 / 24 / 50 (49 beyond a metre) in the W2-W4 planting rounds, 34 / 31 in W5,
  886 of 911 and 900 of 900 W5 clusters with a pair.  All as documented.
- The helper's keys are the served keys: 2,179 of 2,179 Ethiopia and 7,128 of
  7,128 Nigeria cluster-rounds, and a served pair occurs exactly where a
  household has one.  Pinned in the cache-gated test.
- Other countries tried: Malawi 2010-11 to 2019-20 (7 clusters disagree, all in
  2016-17), Burkina Faso 2018-19 and 2021-22 and Niger 2021-22 (none) can be
  counted.  Uganda, Tanzania, Mali, Benin, Togo, Senegal, Guinea-Bissau, Cote
  d'Ivoire, GhanaLSS, Albania, Kazakhstan, Cambodia, Liberia, South Africa and
  Tajikistan raise: no household on the row, no coordinates, or no rows.  GhanaSPS
  declares no `cluster_features`.
- Hash probe against the base: 0 of 575 table, 0 of 2,411 wave, 0 of 48 `btf`,
  0 of 38 framework-import hashes; the same with a no-op inside the helper.
  Positive control, run on the sibling branch
  `sweep/comparable-sets-20261223` (one no-op in `food_kg_factors`): 78 of 575 table, 524 of 2,411 wave and 3 of 38
  framework-import hashes move (Ethiopia, GhanaLSS, Uganda).
- Mutants: 12 of 12 caught.  One ("compare latitude only") survived the first
  version of the test, which now has a pair that differs in longitude alone.
