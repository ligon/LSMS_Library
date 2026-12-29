# Prior-art ledger: GH #2354, Site Q messages without rows

Base: development `74a1a3f92`. Ruling @ligon 2026-12-23: aggregate text is the
default, row detail is the opt-in. The reason is short, readable logs that hold no
example rows (AgWelfare's request).

## What exists, and what was reused

- `quantity_audit._emit_quantity_report` is the only place that warns or raises
  for a finding, and `_format_quantity_report` the only place that words one, so
  the switch sits there. `comparable_sets.format_report` is reached through it.
- #1825 / PR #1828 withhold row text in strict mode inside the audit and coverage
  builds (`_site_q_strict_audit_summary`). That context is unchanged, and it still
  applies with detail on.
- #1767 classifies the ordinary warnings by type for the audit. The classes, and
  so that classification, are unchanged.
- `quantity_reports()` already holds every row. It is where to get them.

## Decisions

- `LSMS_QUANTITY_DETAIL`, read like the strict levers (`1`, `true`, `yes`). Any
  other value keeps rows out. The default is one constant,
  `_QUANTITY_DETAIL_DEFAULT`. An environment variable reaches `make` children and
  wave workers.
- The aggregate text gives class, country, wave, table, field, rows flagged, rows
  and (where the screen has one) rows judged. It leaves out the largest ratio, the
  unit and the crop: each describes a flagged row.
- A screen that could not run prints the error's class only. pandas quotes the
  cell in a conversion error.
- Those warnings are now issued after the `except` block. With warnings turned
  into errors, the failure used to come back as the warning's context.

## Measured

Cache hashes, base against this change: 0 of 579 `_table_cache_hash`, 0 of 2,436
`Wave._input_hash`, 0 of 51 `build_transforms_fingerprint`, 0 of 38
`framework_imports_fingerprint`.

Out of scope: other guards still print a few example keys or values (the grain,
`dfs:` merge, date-parse and id-walk messages, for instance).
