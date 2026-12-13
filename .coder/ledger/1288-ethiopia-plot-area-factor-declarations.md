# GH #1288 — Ethiopia plot area conversion source declarations

## §1 Scope and exact red

With the stock product at `661d8826e837` and four invented Stata inputs,
replacing only the W1 WB local-area factor sidecar (equal size and mtime)
left the W1 plot Wave key and Country key unchanged. Normal Country warm
served 0.5 ha for the local estimate, while cold Wave and Country using the
new addressed factor gave 1 ha. GPS, uncovered fields, native units, other
columns and the index were unchanged. The declared W1 geovariables sidecar
is a positive key control. The W1 Country overlay supplies only Sample's
unrelated cluster enrichment.

## §2 Reuse

Read standing ledger, #852/#853 shipped-factor ledger, Ethiopia
`_/CONTENTS.org`, and prior GH #1288 checked Uganda anthropometry source
declarations. The latter uses a literal owner path and fails before reading
if the import-authoritative path disagrees. Reuse `scan_script_data_refs`,
`Wave._input_hash`, `Country._table_cache_hash` and
`Country._make_declared_inputs`; no new scanner, argument or dependency
registry. `local_area_unit_factors` remains the only factor loader.

## §3 Ownership and semantics

The W1–W4 physical plot scripts call the existing conversion through
`plot_features_for_wave`. Each has its own tracked
`ET_local_area_unit_conversion.dta.dvc`. W5 has no file and intentionally
does not borrow, even when it has a farmer estimate. The country note
quotes the historical “are NOT in the repo” claim and corrects it on
2026-09-09. Its later shipped behavior and the existing country schema
apply: convert only eligible estimates without GPS, keep native AreaUnit,
and do not cap a converted value or reinterpret its geographic keys.

## §4 Verification

Require four exact physical source declarations and four private Make
collector paths, with W5 excluded. Exercise the actual W1 producer and
normal Country reads using only invented blobs. Hold keys/units and GPS
fixed, and require the factor replacement to invalidate only its
intended Wave/Country keys. Keep a declared geovariables pointer control
and validate an authoritative source mismatch before any script reader
or writer, including optimized Python. No native data, shared cache,
provider, or hosted statements are part of this check.
