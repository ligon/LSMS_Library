# Prior-Art Ledger — missing-code decisions (GH #2059, #2060, #2062, #2161)

> Per-task ledger (from `TEMPLATE.md`).  Lane brief:
> `sue-compute/tasks/lane-missing-code-decisions-20261221.md`; common brief
> `lane-country-common-20261220.md`.  Branch
> `sweep/missing-code-decisions-20261221`, base GitHub development `ca9424412`.

**Search tier used:** ripgrep + git floor.  The gitnexus MCP server did not
connect this session (connection closed), so `rg` call-site sweeps stand in
for `gitnexus_impact`, and `gh` (read-only) for the github server.

## §1 Task, restated
Four maintainer rulings (2026-12-21) turn served, unlabelled code-shaped
values into missing at the read, through tier-B decisions in
`countries/{C}/_/missing_codes.yml`.  Each decision is keyed on a SOURCE
(file, variable), not on a served table, so one decision reaches every table
that reads that variable.  #2059: Burkina Faso EMC 2014 `pm4`/`pm5` =
9,999,999.  #2060: Niger ECVMA asset purchase/resale all-nine amounts, only
in pairs.  #2062: EHCVM Section 12 `s12q08`/`s12q09` = 9,999 in Benin 2021-22,
Burkina Faso 2021-22, Niger 2018-19.  #2161: every non-age row of the #1983
census queue (`1983-missing-codes-census/tierb_queue.json`, 230 rows), traced
to its source variable; an identifier, a computed value, a labelled code, or
a candidate that cannot be traced to one variable is listed, not decoded.

## §2 Existing machinery (this task's area)

| symbol | path:line | what it does | tested? | reuse / extend / new |
|--------|-----------|--------------|---------|----------------------|
| `load_decisions` | `lsms_library/missing_codes.py` | parses and refuses curated tier-B/C decisions (evidence kinds, labelled codes, `when:`, `pair:`, `value_labels`) | yes (`tests/test_missing_codes.py`, `test_gh1983_review_fixes.py`) | reuse, unedited |
| `decode` / `_when_hits` | `lsms_library/missing_codes.py` | masks codes; every `when:` is evaluated on the frame before any mask, so two symmetric `when:` decisions decode a pair together | yes | reuse (expresses #2060's "paired" with no extension) |
| `apply_on_read` | `lsms_library/missing_codes.py`, called in `local_tools.get_dataframe` | the read-time decode | yes | reuse |
| `config_hash_parts` | `lsms_library/missing_codes.py` | folds the curated file into `Wave._input_hash` by name | yes | reuse: only edited countries' hashes move |
| `niger._na_exact`, `QTY_SENTINELS`, `VALUE_SENTINELS` | `countries/Niger/_/niger.py`, wave scripts | per-script sentinel NA for crop/input quantities (GH #865) | yes | left alone; a decision on a variable a script already NAs changes nothing served |
| census queue | `sue-compute/scripts/tierb_queue.py` + `scripts-mcd/queue_filter.py` | first stage (2,568 candidates) + the s10.8 filter (max-or-≥999, or negative) | re-run here | reuse; the second stage is rebuilt in `queue_filter.py` |

## §3 Definitions & conventions in force
- Tier B: a code adjudicated by hand, with evidence, decoded at the read
  (CLAUDE.md "Missing-value codes in source files"; `docs/guide/missing-codes.md`).
- Evidence kinds are a closed set (`questionnaire`, `documentation`,
  `field-maximum`, `storage-width`, `mass-point`, `impossible`, `issue`); a
  maintainer ruling is recorded as `kind: issue` with the ruling in the
  locator.  No new kind is added: `load_decisions` is in every build
  fingerprint, so editing it is a corpus-wide cold re-warm.
- A code matches in the column's own precision (float32 rule).
- Native access: `get_dataframe(fn, missing_codes=False)`.

## §4 Invariants & assumptions
- A decision names a variable that exists in its file
  (`test_every_curated_decision_names_a_variable_of_its_file`, requires_s3).
- A labelled code may not be curated (tier A owns it); a label read of a
  variable whose code is nowhere a number needs `value_labels`.
- The shipped-decision count is pinned
  (`test_every_curated_decision_names_a_file_the_library_can_fetch`).
- Ages are out of scope by ruling (#2161: "Ages 97-99 are EXCLUDED and stay
  served").  This lane reads "age" as any served `Age` / `Age_months`
  column, including asset ages (see §6).

## §5 Reuse decision

| quantity | decision | reason |
|----------|----------|--------|
| paired decode (#2060) | reuse `when:` twice | `decode` reads `when:` on the raw frame before masking |
| ruling evidence | reuse `kind: issue` | no new kind; see §3 |

## §6 Open questions for the human
(filled below)

## §7 Work log
- 2026-12-21: #2059 committed (`9151fe966`), #2060 (`72ad6f93f`), #2062
  (`17e8c651b`).
