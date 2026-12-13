# GH #1288 Malawi IHPS cluster formatter declared country source

## 1. Task

The stock modern Malawi IHPS `cluster_features` mapping loads a named
country module even when fresh declared bytes key both managed tiers.
Verify the active YAML route before binding its two actual functions.

## 2. Existing machinery

See `1288-declared-python-module-generation.md` and the exact lexical
Tanzania cluster follow-up. Reuse `_exec_declared_source_module` and
standard location specs. `Wave._input_hash` and `Country._table_cache_hash`
already hash the declared `_/malawi.py`. GH #1260 keeps one implementation
and one-line per-Wave callers, tested by `test_gh1260_malawi_panel_geo.py`.

## 3. Definitions

Follow `STANDING.md` and Malawi `_/CONTENTS.org`. The 2013–14 IHPS
cover owns every status. The stacked 2016–17/2019–20 waves take status
only from the Panel cover override and keep independent IHS coordinates.
Stayer and coverage policy, IDs, recall and weights remain unchanged.

## 4. Invariants

Read the lexical configured country source, including when a Wave
mapping path is a symlink. Keep one authoritative implementation, the
status export and exactly the same thin hook. Independent module objects
are fine; do not rely on or alter the ambient named module, generic
loader, timestamp bytecode, routes, source roles or unrelated imports.

## 5. Reuse

Bind the two existing IHPS functions from the same private module
executed by the existing declared-source helper. Preserve other
intentional module names in the three mapping files unchanged.

## 6. Verification

Use real modern Wave and public Country assembly on generated panel
rows with a 0.5-km invented distance; change the threshold only in a
private fixture with unchanged length/mtime and check payloads and
footers. Prove held-name, old timestamp bytecode and lexical shadow
cases. Check untouched nonpanel coordinates, no warm reread, and the
source-free #1260 contracts. No native access or CI.
