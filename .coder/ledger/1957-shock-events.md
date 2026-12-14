# Prior art for shock follow-ups and dates (GH #1957)

Git and ripgrep search at `41b106c9f`. Inherits [STANDING.md](STANDING.md).

## §1 Task

Apply the [December rulings](https://github.com/ligon/LSMS_Library/issues/1957#issuecomment-7679993363)
to the common shock membership and date machinery. Preserve the country
vocabularies, follow-up questions, available precision and native indexes.

## §2 Existing machinery

| Base locations under lsms_library | Use and tests |
|---|---|
| `countries/{Malawi,Tanzania}/_/*_shocks.py` | Identical component parsers, nullable integers, sentinel labels, upper bound sources and warning texts. See `test_gh1917_shock_dates.py`. |
| `countries/{Niger,Burkina_Faso,Mali}/_/*_shocks.py`, `Uganda/_/uganda_shocks.py` | Duplicated checks for recorded answers. EHCVM membership errors are defined inside dynamically executed leaves. See `test_gh1917_ehcvm_shocks_occurrence.py`. |
| `datetime_parse.py:495–647,822` | Per-wave classification, filing, cache stamps and scoped replay. See `test_gh1045_parse_datetime.py`. |
| `country.py:3398,6700,9777,10062,13647`, `local_tools.to_parquet` | Existing date reports on wave and country artifacts. Reuse their storage. |
| `_parallel_waves.py:440–515`, `_formatting_leaf.py:7` | Warning classes must be importable. The private leaf namespace has no import path. |
| `_build_registry.py:723`, `test_gh1288_shocks_leaf_generation.py` | Framework imports are fingerprinted. Verify the new dependency with a mutation. |

## §3 Definitions

Use `data_info.yml` under `shocks`, the country registrations, #1917 and the
December 13 ruling. A raw answer can establish follow-up even if its served
value is missing. A shock date can have only a year or only a month.

## §4 Invariants

Per STANDING §4. Preserve False, 0 and release fillers as evidence. Ignore
blank text. Malformed labels stay loud. Recognized nonanswers remain missing.
An impossible numeric component becomes missing and is counted. Preserve
other components and old dates. Count old dates only against documented
recall windows, using a conservative bound when interview dates vary.
Use the same public diagnostics on cold and warm reads of a requested wave.

## §5 Reuse

Consolidate the two existing component parsers and the repeated membership
predicate in an importable module. Keep survey vocabularies local. The general
`parse_datetime` admits a wider range of names and numeric strings, uses
a fixed 1800–2100 range, and imputes partial dates for date-valued columns.
Shock questions retain their own label and year bounds. Use the existing
date ledger, report fields and wave-scoped replay. Keep `ShockDateWarning`
as the caller's filter for this diagnostic.

## §6 Decisions

Test cold and warm reads with distinct wave findings, a new process, a
parallel worker, and strict reads of a wave with three empty optional fields.
Check that a release change which introduces an unknown label remains a
build failure through Make.

### Follow-up on the Tanzania subset and the explicit Make backend

The first native 2010-11 cold request showed the same report twice.
`Country._serve_with_proven_empty_visits` first checks the slice for
#1829 and a positive visit then reuses the same bytes. The #891 union on
a later 2014-15 request may include that 2010-11 visit for publication.
Follow `datetime_parse._strict_date_consumer` for the request boundary.
The full ledger is needed until the cache is written. Only the requested
rounds belong in the caller's report. Include a parallel build because
`_parallel_waves.relay` carries both warnings and filed reports.

On development and on the first candidate the explicit Make backend
refused to serve Tanzania after the country recipe overwrote the prepared
2019-20 input. `Country._aggregate_wave_data.fresh_make_country` already
checks all prepared hashes and reads the union of their date stamps. Use
the existing Tanzania livestock command-line opt-in for the three known
shock files, with their own inventory and YAML ownership. Keep all checks
and direct Make rules intact. See `test_gh1288_tanzania_livestock_prepared_make.py`,
`test_gh1288_shocks_leaf_generation.py` and Tanzania's `_/Makefile`.

### Review of the shared nonanswer vocabulary

The closure walk in `_build_registry._closure_parts` follows globals
used in the function body. Binding `_DONT_KNOW` as a default argument
hid the month vocabulary from the wave and country hashes. A change
that reclassified May as a nonanswer then left all six countries' keys
unchanged. Resolve the default inside `shock_component`, as for
`_MONTHS`. Keep the explicit empty tuple for the EHCVM adapters.
The mutation test checks both the parsed value and the script import
fingerprint.
