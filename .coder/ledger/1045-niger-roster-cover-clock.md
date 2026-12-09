# Prior-art ledger — #1045 Niger roster cover clock

Search tier: ripgrep + Git (exact c1eed022). Inherits `STANDING.md` and
`CLAUDE.md` §Dates. See `1045-calendar-inventory.org` Kind 5.

## §1 Task, restated

Bind Niger 2018-19 and 2021-22's existing `household_roster` cover operand to
each wave's own visit-1 Gregorian ISO date grammar. This is an internal
reference clock, not a served DOB/date or a different age estimator.

## §2 Existing machinery

| Pipeline | Anchor | Decision |
|---|---|---|
| Calendar YAML recognition, extraction and assignment | `country.Wave.column_mapping` / `grab_data`, `datetime_parse` | Reuse `is_datetime_spec`, `spec_source_vars`, `apply_datetime_specs`, `assign_datetime`, `parse_datetime`. |
| Own clock | Niger `2018-19` / `2021-22` `_/data_info.yml`, `interview_date.myvars.int_start` | Use the same own `s00q23a`, grammar and sentinel policy in roster `df_temp`. |
| Age and DOB | own-wave `_/mapping.py::household_roster`, `Age`, `local_tools.age_handler` | Keep existing nominal year fallback, reported-age arbitration, component treatment, and negative-age handling. |
| Narrow versioning | `Wave._input_hash`, existing internal MONTH token, `explicit_build_dependency_fingerprint` | Add distinct YAML DATE ownership using exact wave/table/operand identity and excluded roots explicitly. Country already composes Wave hashes. |
| Parser ownership audit | `tests/test_gh1045_parse_datetime.py::TestScopedTag` | Follow the YAML grabber's list of named sibling `dfs` blocks. Check the exact registered source, target, subframe and full grammar. |

## §3 Definitions in force

Niger `_/CONTENTS.org` §Explicit parsing of the EHCVM interview clocks:
both cover sources are unzoned Gregorian ISO, only 2018-19 has the
literal `##N/A##` separate from blanks. The 2018-19 DOB formatter recognizes
French month names; 2021-22 uses numeric components and coerces the
dot sentinel for day/year. The roster consumes only own `s00q23a` and
discards the internal date after computing Age. Public `CALENDAR_TABLES`
and `lsms_library/data_info.yml` describe served fields, not this operand.

## §4 Invariants and evidence

The existing stock generated red accepted an invented slash date as an
Age clock while the public interview table refused that string. This
does not show that the held releases contain such values. The previous
YAML-only trial fixed that split but a parser-only edit moved no roster
fingerprints. Do not add a public calendar column, global roster tag,
TIMEZONE, alternate date grammar, year heuristic, age estimator, or
selected-script receipt. Ordinary YAML report/strict handling stays stock.

## §5 Reuse decisions

Keep the YAML grammar and source selection already used by the public
visit-1 clock on the same release. Extend only the exact internal
calendar-token pattern for YAML DATE; it is not a MONTH script case.
Whole-config revision cost and parser-only dependency scope are different.

## §6 Open questions

No held data validation, dependency release or claim of native age changes
in this scope. Future real malformed-clock evidence is a separate question.
