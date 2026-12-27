# Required columns on single-round reads (GH #2471)

Grounded on cfea9c0ae with Git and ripgrep. GitNexus was unavailable.

## §1 Task

A nonempty round should expose the required columns of its country table.
The 2026-12-24 ruling calls for typed missing values and the existing warning.
It changes the #1742 subset rule only for required columns. A script requires
an explicit exception. The six Albania cases were approved.

## §2 Existing machinery

| Site in lsms_library | Purpose | Existing checks |
|---|---|---|
| country.py:2158 and 2182 | _required_scheme_columns and its optional complement | test_gh1742_ordered_column_receipt.py |
| country.py:2215 and 8992 | structural absence and the guard on a successful empty build | test_gh1742_composed_empty_absence.py |
| country.py:6196, 13666 and 13778 | _finalize_result and the declared then canonical dtype passes | test_schema_consistency.py |
| country.py:7711 and 7772 | missing-column refusal and script detection | test_dvc_caching.py |
| country.py:6633 and null_read_audit.py:494 | check_declared_columns on the served rows, including warm reads | test_null_read_guard.py |
| feature.py:1097 and 1428 | align each frame, drop all-null columns and concatenate retained countries | test_feature.py |

## §3 Definitions

Follow STANDING.md §§3–4, CLAUDE.md on null reads and the canonical
lsms_library/data_info.yml. A required payload column is a non-structural
entry of the country's scheme without optional: true. Index names count
toward presence. LSMS_READ_STRICT=1 makes Site B raise NullReadError.

## §4 Invariants

Source, mapping, dropped-subframe and missing-wave failures must propagate.
Keep normal producer column receipts, optional fields, observed cells,
attributes, wave coverage, row identities and all cache hashes. Zero-row
outputs keep the #1742 rules. The country notes govern interpretation.
In Albania the 2004 PSU refers to 2002. Codes 995 and 999 carry no PSU.
No retrospective geography or new weight can be inferred by this patch.

## §5 Reuse

Extend _finalize_result after the row and coping checks. Reuse the scheme
reader, dtype functions, script detector and Site B. The only new declaration
is a country-local list of precisely explained exceptions. Optional flags
cover the entire country and cannot represent individual script rounds.
Preserve required columns in Feature after canonical index alignment.

## §6 Open decisions

No new source mapping is proposed. GhanaLSS money-only food rounds have an
independent script correction. Any candidate source for an unpopulated field
needs a separate decision before wiring.

## §7 Validation and boundaries

The #1742 receipt proves a YAML producer omitted an optional column.
A script cache can lack that information. An assumed-fresh read is
row-only for optional fields. A two-wave fixture with an optional field
only in the second round reproduced all three cases. An earlier version
also tried to inspect the country scheme on every Feature provider. A
provider exposing just the table can legitimately lack that method.
The real Country supplies its requirements. Keep method-only providers
in the pool and preserve their previous treatment of all-null columns.

On development, six standalone Albania reads failed the script guard
and 27 other reads omitted required fields. I compared the 33 round
requests in 13 countries on an isolated root, after one build, after
building all rounds, with assumed-fresh reads and via Feature. Every
route exposed the 61 missing fields, each empty and named by a warning.
On matched reads all earlier payloads and normalized keys agreed. The
2008 Albania plot identifier is categorical cold and text when pooled.
Its values agree. The synthetic tests also exercise a script that exits
successfully without writing data, a failing script and a repeat read
of a cache produced before a schema failure.

Strict reads failed on every one of the 33 requests. Six reached a
pre-existing sample dependency first. With total food valued at median
prices, strict Niger 2014-15 and Uganda 2019-20 now fail on the required
cluster coordinates. Malawi 2004-05 already failed and reaches this
check first. Normal calls still allow the warning.

The framework fix leaves 599 country hashes, 2,565 wave hashes, 55
build fingerprints and 38 country framework import fingerprints intact.
The focused run passed 580 tests. The country notes distinguish coverage
of Albanian covers from that of the weighted sample, document a possible
Panama weight and record why additional survey fields in GhanaLSS, Iraq
and Tajikistan cannot simply be substituted.

## §8 Aggregate and pooled reads

The combined drafts exposed 26 finalizer calls bound to stand-ins without
the new helper. Resolve the helper on Country so these calls still reach
the same checks. Place absent_columns in the module audit with the other
per-country read functions.

The Value-only asset view has an earlier structural requirement
(`1710-asset-aggregate.md`, §5). A missing required Value column raises
KeyError. A supplied column with only nulls keeps its null totals. Scope
that distinction to the requesting Country during an aggregate read,
following the existing label-selection context, and leave the original
error and empty-result handling in _aggregate_asset_labels. Three
single-round label forms failed to raise on the previous revision.

Mali's S05 has two price slots and no quantity field. EAC-I reports
quantity, making it required in the shared scheme. The earlier S05 test
and notes described a three-column Feature projection. The new tests
compare all four columns, including Quantity and the native product code,
and separately check the original projection for a provider without
declared requirements. Neither source nor the label crosswalk changes.
