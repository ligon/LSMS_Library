# Household identity on cached reads (#2748, #2747)

## §1 Task

Check that every ordinary household table follows the active crosswalk.
A reused Country, a cold reader and a warm reader must agree after paired
private JSON additions, edits and removals. A fresh reader trusting a
valid, unconverted Make product still needs the normal finalizer.
Test the consequences for the #828 food coverage fixture and the
#1696 Mali parcel receipt using invented rows and explicit maps.

## §2 Existing machinery

| Owner | Responsibility | Reuse |
|---|---|---|
| country.py, Country._compute_panel_ids and load_json_cache | Private JSON precedes installed JSON. Runtime never republishes it (#1468). | Preserve precedence and the #1590 refusal and retry path. |
| country.py, _own_table_cache_hash, Wave._input_hash | Installed JSON enters each build. Private panel membership matters to the later sample hook. Country rows can already carry renamed IDs. | Distinguish country and raw Wave dependencies. |
| country.py, _serve_with_proven_empty_visits | A changed private pair currently refreshes a reused sample reader only. | Cover other consumers of updated_ids. |
| country.py, _read_assumed_fresh_cache, _finalize_result | A trusted country hit precedes the lazy load. A Make cache can carry original identifiers. | Keep ordinary coverage, finalization, the conversion flag and the cluster join. |
| local_tools.id_walk, _parcel_operand.walk_country | Apply a single rename, respecting proven conversion and indeterminate chains. | Keep #1245 decisions and preserve the evidence used by the parcel check. |
| tests/test_gh1590_wave_failure_manifest.py | Synthetic survey with actual Country and Wave reads, invented inputs, private cache and configuration. | Reuse the fixture. |
| tests/test_food_expenditure_coverage.py, reads | The fixture replaces _aggregate_wave_data for Country and Feature. A trusted reader can also ask for both JSON maps. | Extend the permitted requests by those two names only and check an unexpected name still fails. |
| tests/test_gh1696_parcel_country_carrier.py, estate | The temporary Mali and Niger trees supply the real country compiler and synthetic parquet rows. | Exclude installed crosswalks from the copy. Give the fixture its own membership and explicit identity map. |
| _parcel_operand.py, walk_country and project_country | A matching pending raw-key witness allows an observed ID walk and a receipt for the actual returned rows. | Compare lazy and preloaded reads for both an explicit identity map and a rename. Retain the substituted-key refusal. |

## §3 Definitions

See STANDING.md §3, docs/guide/caching.md, the #1245 ledger and
ehcvm-panel-proxies.md. Private crosswalk choices apply to each JSON
individually. The trusted-cache promise covers matching inputs. It
does not certify that every table has been renamed.

See `1696-applied-household-map.md` and `1696-parcel-country-carrier.md`.
The Mali #1696 note says “The receipt on =plot_inputs= describes only
the parcel rows and does not cover =Farm-level=.” Niger's 2018-19
and 2021-22 receipts each need their own source evidence. A synthetic
map cannot give a sibling wave or another country the selected receipt.

## §4 Invariants

Inherit STANDING.md §4. Keep the two maps separate. Do not create an
extra household link, change weights, bypass the last cluster join,
reinterpret a stale cache as fresh or guess the direction of an
unmarked cycle. Check identity by tracking distinct values, not counts.

An explicit own-wave empty map provides evidence of an identity walk.
An absent wave entry provides none. Preserve the original raw receipt
on disk. When the household key changes behind that receipt, withhold
all applied-map and returned-key evidence. Keep the trusted-cache
coverage bypass and the existing food values and warnings.

## §5 Reuse decision

Keep the existing single-pass walker and reader. Add source-free
counterexamples to the tests of private sample overrides and of trusted
country reads. Use Git and ripgrep for the call graph. The relevant
paths are listed in §2. Affects users of panel tables, including
derivation inputs. Scope the private rename dependency to country rows. The producer
change itself affects the shared build fingerprint.

Extend only the two fixtures and their controls. The food fixture supplies
empty maps, and the parcel fixture uses the real loader on generated JSON.
Keep the public loader and the receipt checks in production unchanged.

## §6 Open questions

No new linking rule is proposed.

## §7 Verification and revision

The first correction passed 296 focused tests with four skips. It moved
277 country keys and no wave keys. Independent, synthetic review still
found three paths to stale IDs. Ten of fourteen adversarial cases failed.

- The public diagnostic bypassed the table wrapper. Refresh in the shared
  aggregation path before combining waves and writing the country result.
- A Make country recipe already doing the walk saw the installed files.
  Copy private JSON through the existing verified input mechanism and
  check for an override that first appeared during the build.
- A map property could load repaired JSON after a failed table call and
  retain an obsolete fingerprint. Record the inputs during the map load.

All fourteen cases then passed. Regressions cover the diagnostic,
property recovery, both raw and walked Make results, private inputs
added or changed during Make, and the trusted read without a hash probe.

The revised source-free hash probe against development at 479078593
moved all 534 country keys and 2,320 of 2,338 wave keys. The shared
producer change requires that one-time rebuild. No callable was excluded
from the fingerprint. These measurements cover registered keys and do
not estimate elapsed rebuild time. The crosswalk addition and removal
tests check that later private rename edits keep the raw wave hash stable.
Map properties remain lazy. Finish editing before requesting a table.

A second review found a distinct membership dependency. A private link
can change a producer's value with no change in the household rename.
Both JSON choices now enter country keys for a panel survey. A producer
can aggregate away the household index. Raw wave keys keep their own
dependencies. A separate incomplete legacy parquet exposed a discrepancy
between a first trusted read and a retry. The two read paths now share
the ordinary optional-map policy and keep corrupt JSON retryable.
The #1275 synthetic double supplies the two new constructor inputs.

The generated regressions exposed two test assumptions. On development
`479078593` all 53 selected cases passed. Of 31 corresponding checks on
`a60de4d41`, seven rejected the new map request in the food stub and one
expected a trusted lazy read to leave its parcel key unverified. Both
assumptions conflict with §§1–4. This comparison used the Burkina Faso
and Malawi food cases and the full set of earlier failing checks from
the other six modules.

With both fixtures corrected, all 338 selected checks passed offline,
including 102 food coverage cases, 41 parcel cases and 13 #2748 cases.
Both trusted reader modes returned the same invented household and
cluster at each map revision. The stored parcel receipt was unchanged.
Substituting a different household key withheld all three fields that
depend on observing the walk. The food loader rejected an unknown table.
These checks exercise the loader on synthetic rows and establish no
new survey links.
