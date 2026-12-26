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
