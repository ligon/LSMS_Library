# #1116 — wave-provenance maintenance authority

## Reuse

- [Standing ledger](STANDING.md), source and release invariants. A catalog
  lookup cannot establish a different held release.
- `scripts/backfill_wave_provenance.py` already separates candidate selection
  (`resolve`, `_resolve_not_wb`) from admissibility and reporting
  (`main.stamp`, `changed_by_write`). Reuse both, without a policy change.
- `tests/test_wave_provenance.py` already covers override ID correction,
  held-release guards, ordinary external hand edits, non-discoverable country
  conflicts, and dry-run non-mutation. Reuse its temporary country root,
  catalog stub and Org review parsers. The missing acceptance is exact
  old/new field reporting for hand edits to already-stamped generated fields.

## Scope

Document the deliberate authority in `CONTRIBUTING.org` and correct the
non-WB resolver's description. The generated regression varies the catalog
override, external override, and non-WB generated note cases. Existing
shipped provenance and backfill execution policy are unchanged. The test
does not establish supplier bytes, current catalog values, or publication.
