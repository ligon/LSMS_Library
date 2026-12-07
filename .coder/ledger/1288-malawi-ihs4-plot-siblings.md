# GH #1288 — Malawi IHS4 restricted Module D sibling source closure

## §1 Task

Fix the active 2016–17 cross-sectional Module D binding for plot_labor and
plot_features. At hosted 881d9bb0, both have country builders. Both miss this
tracked source in strict Make and omit its fingerprint from their Wave and
Country keys. The matching crop_production route sees the same file as a
positive control. plot_inputs uses the corrected route in exact private
parent 93fb0c4a. None of these findings requires a new scientific decision.

## §2 Existing machinery

Use git and rg source search. Reuse Malawi/_/malawi.py read_module_d_columns,
used by crop_production and the private plot_inputs correction. It performs
only metadata and requested-column reads through held bytes or DVCFS and
cleans up its temporary file. Reuse _labor_source_reference and its existing
_seed_source_reference binding for physical provenance. Use the existing
script path scanners, Wave._input_hash and Country._make_declared_inputs.
Tests are test_malawi_plot_inputs_cached_reader, the labor cached-reader
test, and test_1120_malawi_labor_observations.

## §3 Definitions

See STANDING.md §§2–4, lsms_library/data_info.yml, and Malawi/_/CONTENTS.org
entries for GH #1287 and 2016–17 labor. Restricted decode is an existing
exception because an unused free-text column does not decode. Preserve
both tables' stated grain, selected columns, source coordinate, missing
plot handling and family/hired/other labor definition.

## §4 Invariants

Only the cross-sectional D source spelling and its reader delegation
change. Every requested column and decode option, Panel route, provenance
identity and original physical row offset stays. The driver-relative
literal is witnessed by both graph consumers. No Make recipe, library
framework, source descriptor payload, result schema, or cache override
changes. No operator action on actual data caches.

## §5 Choice

Reuse the shared restricted reader and the same relative literal used by
crop_production rather than adding normalizers or more copies. Resolve
the literal against the wave driver's parent for reading. Labor provenance
uses the same relative literal and the existing script_path anchor.

## §6 Verification

Require the same tracked D to appear in both strict inventories, plus
positive 2016–17 Wave and Country rekey on controlled D digest change and
a negative 2019–20 Wave control. Preserve the labor AST provenance check.
Generated reader controls exercise existing L1 and fallback, selected
columns, omitted fields and cleanup on failure without survey records.
Keep strict graph evidence separate from native all-wave lifecycle proof.
