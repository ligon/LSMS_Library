# Current EHCVM shock documentation (GH #1958)

## §1 Task

Bring the active shock descriptions into line with #2172, #2208 and
#2507. All three merges are on development at `60ea6d443`.

## §2 Existing machinery

Git and ripgrep located the following paths under `lsms_library/`.

| Path | Rule | Tests |
|---|---|---|
| `ehcvm.py:2064,2137` and the five countries’ `_/mapping.py` wave hooks | Build the set or the ranked positions before checking occurrence. | `test_gh1562_coping_build.py` |
| `countries/Benin/_/benin_shocks.py:148` and the sibling modules | Count occurrence and exclusive follow-ups. The body is shared below each vocabulary. | `test_gh1958_ehcvm_shocks_occurrence.py` |
| `shock_events.py:124` | Validate each reported component independently. | `test_gh1957_shock_events.py` |
| `countries/CotedIvoire/2021-22/_/mapping.py:368,572` | Resolve missing and repeated keys and count dates on retained reports. | Both `test_gh1958_civ_*.py` files |

## §3 Definitions

See [STANDING](STANDING.md) §3, the `shocks` entries in `data_info.yml`,
each country’s #1958 notes, and [the cover ruling](1958-civ-keys.md) §6.
Togo’s first wave is 2018. Guinea-Bissau uses Portuguese month labels.
Côte d’Ivoire records a numeric occurrence answer and a single date.

## §4 Invariants

[STANDING](STANDING.md) §4 applies. Keep the 2018 coping set distinct
from severity rank. The narrower 2021–22 follow-up window cannot limit
occurrence. Country declarations enter cache hashes even for comments.

## §5 Reuse

Use the existing schema notes and shocks skill. Preserve the historical
comparisons in [#2172](sweep-ehcvm-shocks-20261218.md) and
[#2208](sweep-ehcvm-b-20261220.md) and the later country ruling.
Compare the isolated country comments against the unchanged declarations.

## §6 Open questions

None. The key and date decisions are recorded above.

## Phase 3 verification

- OK (§§2–5). The schema and skill describe the five additional
  occurrence hooks, the 2018 set and severity rank, and the 2021–22
  date sources. The later Côte d’Ivoire rule applies to individual
  household and shock keys. No column or algorithm changes.
- OK (§4). The separate comments in `CotedIvoire/_/data_scheme.yml`
  and `CotedIvoire/2021-22/_/data_info.yml` affect the country and
  2021–22 hashes respectively. Allow one refresh of the 23 declared
  country tables and the corresponding 23 wave fingerprints.
