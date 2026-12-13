# Prior-art ledger — Tanzania harvest-end months (#1045)

Base: 3fbd50782c769cb0319359291cbcce18c718f8d4, the private calendar inventory
checkpoint. Standing constraints: `STANDING.md`, `CLAUDE.md`, `AGENTS.md`.
Sources inspected: country notes including #113, #114, #637 and #1045,
ripgrep and exact Git source, public dictionary only. Diagnostic receipt:
`isa-1045-tanzania-calendar-residual.9wN3cRPT`, seal
`98f257697fe443a9b7269e075d4512b1b223107f1e121e66b9af985c89fc628f`.

## Scope and reuse

- The two shipped wave drivers bind three numeric end-month fields:
  `ag4a_24_2` (4A seasonal), `ag6a_07_4` (6A fruit),
  `ag6b_07_4` (6B other perennial). Use the established parser's
  `kind="month", calendar="gregorian"` for numeric January–December.
  The questionnaires do not authorize inference of a year, day, start month,
  or planting time for this column.
- Both official 4A dictionaries distinguish explicit 0, harvest not
  finished, from January–December. Missing month is the existing result.
  Admit it as structurally not applicable before parsing, not as a fatal
  sentinel. Do not extend the exemption to 6A or 6B. Keep the exact
  numeric-to-nullable-int admission before parsing: named months do not
  become values, and an invalid fractional numeric still refuses the build.
- `Tanzania/_/CONTENTS.org` #637 native grain keeps distinct crop+module
  records, including the same crop/plot in two modules, with separate
  windows, no date collapse and no changes to quantity or sales attachment.
  The old `max` in the historical inventory is superseded.
- `1535-crop-month-carriers.md` and canonical `data_info.yml` require native
  numeric month output and nullable text as the public common carrier.
  Reuse the same finalize/cast. Do not declare a new canonical month/date type.
- `1045-date-parser.md`: reuse `parse_datetime`, the per-wave reports and
  `to_parquet(datetime_audit=...)`. Script Wave replay already uses the
  opened footer, ordinary Country writes and warm reads already replay the
  ledger, and fresh Make can merge prepared wave date reports. Retain the
  existing Country producer and other modes; verify them before any
  additional framework changes.
- The existing `internal_month_operand_fingerprint` already binds exact
  producer/table pairs to the shared parser closure, including parser edits.
  Reuse it for just these two Tanzania pairs, without editing the general
  registry, adding an all-country transform tag, or changing any public
  date/crop contract. Country/wave module source edits still affect
  Tanzania's existing whole-directory initial file hashes.

## Verification oracle

Compare generated native and public frames on the exact old and new
producers, including 1, 12, blank, explicit zero, and distinct rows for
one crop across modules. No parser-derived day, month or output key.
Confirm structural 4A zero is silent even in strict mode, while perennial
zero is not a code and range failure remains audited. Prove no month-name
admission and no fractional cast change. Verify reports in both Wave
footers, ordinary Country default cold and fresh-process warm, and actual
explicit Make plus reuse; verify an instrument-eligible strict request.
Measure parser-only mutation on exact positive and negative hashes.
If a mixed-selection or alternate legacy writer needs a separate option
or report policy, record the boundary before extending scope. Use only
generated private sources and isolated roots.
