# Household identity on cached reads (#2748, #2747)

## §1 Task

Check that every ordinary household table follows the active crosswalk.
A reused Country, a cold reader and a warm reader must agree after paired
private JSON additions, edits and removals. A fresh reader trusting a
valid, unconverted Make product still needs the normal finalizer.

## §2 Existing machinery

| Owner | Responsibility | Reuse |
|---|---|---|
| country.py, Country._compute_panel_ids and load_json_cache | Private JSON precedes installed JSON. Runtime never republishes it (#1468). | Preserve precedence and the #1590 refusal and retry path. |
| country.py, _own_table_cache_hash, Wave._input_hash | Installed JSON enters each build. Private panel membership matters to the later sample hook. Country rows can already carry renamed IDs. | Distinguish country and raw Wave dependencies. |
| country.py, _serve_with_proven_empty_visits | A changed private pair currently refreshes a reused sample reader only. | Cover other consumers of updated_ids. |
| country.py, _read_assumed_fresh_cache, _finalize_result | A trusted country hit precedes the lazy load. A Make cache can carry original identifiers. | Keep ordinary coverage, finalization, the conversion flag and the cluster join. |
| local_tools.id_walk, _parcel_operand.walk_country | Apply a single rename, respecting proven conversion and indeterminate chains. | Keep #1245 decisions and preserve the evidence used by the parcel check. |
| tests/test_gh1590_wave_failure_manifest.py | Synthetic survey with actual Country and Wave reads, invented inputs, private cache and configuration. | Reuse the fixture. |

## §3 Definitions

See STANDING.md §3, docs/guide/caching.md, the #1245 ledger and
ehcvm-panel-proxies.md. Private crosswalk choices apply to each JSON
individually. The trusted-cache promise covers matching inputs. It
does not certify that every table has been renamed.

## §4 Invariants

Inherit STANDING.md §4. Keep the two maps separate. Do not create an
extra household link, change weights, bypass the last cluster join,
reinterpret a stale cache as fresh or guess the direction of an
unmarked cycle. Check identity by tracking distinct values, not counts.

## §5 Reuse decision

Keep the existing single-pass walker and reader. Add source-free
counterexamples to the tests of private sample overrides and of trusted
country reads. Use Git and ripgrep for the call graph. The relevant
paths are listed in §2. Affects users of panel tables, including
derivation inputs. Scope any additional invalidation to country rows.

## §6 Open questions

No new linking rule is proposed.

## §7 Verification

Three synthetic counterexamples failed on the original implementation.
Six focused cases now pass, including the raw Make product, a two-cycle,
a changed mapping with the same file length, removal and recovery after
malformed JSON. A wider synthetic check passed 122 and skipped four.

The source-free hash probe against development at 479078593 changed
277 of 534 country fingerprints across 12 panel surveys and zero of
2,338 wave fingerprints. A one-time rebuild of the affected country
tables prevents an old private walk from surviving removal of an
override. This count measures invalidation, not elapsed rebuild time.
Map properties remain lazy. Complete edits before reading a table.
