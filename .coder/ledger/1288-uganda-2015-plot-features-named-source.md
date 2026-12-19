# Uganda 2015–16 plot features and declared country source (#1288)

Grounded by exact Git source and ripgrep, on 1ef816d0. Inherits [STANDING.md](STANDING.md).

## §1 Task

Verify that ordinary 2015–16 plot features use the country module bytes that
the actual Wave and Country keys already declare. The stock leaf imports
`plot_features_for_wave` by name before it reads the two parcel files.

## §2 Existing machinery

- `Wave._input_hash` and `Country._table_cache_hash` both bind the configured
  country source, and `_build_wave_script_target` runs the stock relative rule.
- `local_tools._exec_declared_source_module` executes the declared path source
  rather than timestamp bytecode. See the tests in [Tanzania source](1288-tanzania-plot-features-source.md)
  and [Uganda livestock](1288-uganda-livestock-country-import.md).
- `test_gh1288_malawi_2016_plot_features_named_source.py` exercises cold A,
  same-stat stale-bytecode B, independent clean B, and warm with stock Sample.
  `test_gh1288_nigeria_nested_roster_source.py` supplies a generated-only
  cache companion with the real all-wave Sample hash and scope.
- `test_gh1120_uganda_locating.py` pins two-cover membership and precedence.
  The [fixed-STORAGE checkpoint](1287-uganda-plot-features-runtime-checkpoint.md)
  did not certify the original script's freshness.

## §3 Definitions

Uganda `_/CONTENTS.org` says a shared axis name is not a shared vocabulary.
A lasting parcel key is `{parcel}_A` (owned AGSEC2A) or `{parcel}_B`
(use rights AGSEC2B), not a seasonal crop/plot key. Area prefers GPS and falls
back to the farmer estimate before conversion to hectares. `AreaUnit` still
records source acres and `SelfReportedArea` stays a separate input.
2015–16 Sample uses `gsec1.dta` and `AGSEC1.dta`; the household cover owns
its recorded parish `v` and cross-sectional weight, and `ea` is not `v`.

## §4 Invariants

Two physical roles and synthetic raw household IDs must survive the actual
Wave's Make recipe. Ordinary Country must walk them to canonical IDs, then
join `v` via public unsliced Sample with all eight visits still registered
(#1897). A generated Sample companion only supplies the unrelated seven
visits, not evidence of their production. Keep raw-free warm serving, exact
requested coverage, original keys and output schema, scientific mappings,
Make policy, and separate country compiler behavior.

## §5 Reuse decision

If RED is reproduced, reuse the stock declared-source executor with just
this Wave leaf's lexical country file. The private test's equal-width
conversion constant change is only a typed observation marker, never a
production arithmetic change. No import machinery or policy change.

## §6 Open questions

None for the bounded test. The separate Country compiler, other Wave leaves,
actual data, and held artifacts are outside the experiment.
