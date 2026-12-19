# #1288 JSON crosswalk reader may accept structural corruption

## 1. Task

Present invalid panel_ids and updated_ids JSON must not turn into optional
absence, a silently overwritten key, or an unusable ID walk. Extend the
existing failure/retry protection for parseable but invalid inputs on the
ordinary JSON reader. This is the JSON boundary, not publisher or linkage
policy, and it does not reopen the landed malformed-text part of #1590.

## 2. Existing machinery

Git/ripgrep and Python JSON parsing. The current Country reader already
keeps the same private/committed JSON then legacy parquet priority under
both build backends (#1468). _aggregate_wave_data guards the initial
updated_ids load, _compute_panel_ids resets an unexpected failure for
retry, and local_tools.id_walk expects a wave-to-dictionary of strings.
Reuse the exact existing candidate order and errors for lexical/encoding
failure. tests/test_gh1590_wave_failure_manifest.py has generated repeated
failure/recovery checks. The #894 and #1468 ledgers reserve producer work
for offline reviewed publication and retain legacy missing-source behavior.

## 3. Definitions

The tracked JSON is a SOURCE, not a Make target. The validated JSON root
is an object. The current public updated_ids interface expects wave keys
with object ID maps, whose mapped targets are strings. A valid empty JSON
object can stand for no mappings. Existing panel_ids object payload may
hold legacy forms and is not restricted to a new layout. JSON object keys
must define a single key identity, including nested objects. Do not log
keys or their mapped values. Inherit STANDING §§3–4, CLAUDE country-root
and crosswalk rules, and keep country-specific derivations unchanged.

## 4. Invariants

Recognize wrong object type, duplicate keys, and unusable updated_ids
mapping types at the existing present-JSON read. No seed reading,
renaming, eviction, rewriting, switching to a lower priority candidate,
producer run, new source access or generation inference. Missing files,
intentional empty maps, genuine legacy parquet-derived inputs and the
explicit assume-cache-fresh route retain their preceding behavior.
No new wave/ID provenance, linker, geographic or data shape policy.
Stock tracked inventory is verified solely via count and type summaries.

## 5. Reuse and checks

Add one private reader helper to the existing JSON route. Use a dedicated
RuntimeError subtype so it does not pass the optional ValueError catch,
and the existing retry and preservation behavior remains intact. Test
public ordinary cold/warm, both names, repeated failure then same-object
repair, both backends' direct reads and priority preservation.

## 6. Delivery

Private exact tree and source-free tests. No replacement of actual source
bytes, native compatibility claim or expanded CI. Keep the #1288 umbrella
open and land any fix in the single compatible successor.
