# Ethiopia ESS community price weights (#2632)

Search used ripgrep and git against development at `17afaa601`.

## §1 Task, restated

Serve the 84 reviewed ESS section 10B community price reports with the
inferred gram unit in `community_prices`. Retain the original total
Birr and weight, mark the rows and expose the survey fields.

## §2 Existing machinery

| Symbol | Location | Use | Checks |
|---|---|---|---|
| `community_prices_for_wave` | Ethiopia/_/ethiopia.py | Keep availability, mapping, food scope and the original first-reading rule | #1287 and the raw comparison |
| `_other_sellers` | lsms_library/crop_valuation.py | Reuse the median excluding a whole area, after one vote per area | Compare with literal exclusion |
| `derive_cs07_inferred_grams` | Niger/_/niger.py | Follow the reviewed-set guard and unit-only derivation precedent | #2335 |
| `Country.derivation_inputs` | lsms_library/country.py | Recover the actual code and price basis independently of the served unit | Replay all affected rows |

## §3 Definitions and conventions in force

See STANDING.md §3, Ethiopia/_/data_scheme.yml under `community_prices`,
and Ethiopia/_/CONTENTS.org under “Community prices are a different
event” and “Five-wave community-prices compiler checkpoint”. The quote
is at `(t,v,j,u)` and the recorded price is for the entire quantity.

## §4 Invariants and assumptions

Compare positive available quotes of one native item within a single
wave. Keep one vote per area and exclude the target area. The two
questionnaires allow grams. Other markets corroborate the interpretation
but cannot establish what an individual interviewer meant. Keep the
inference distinguishable from direct gram answers. Household purchases
are a separate validation source only.

## §5 Reuse decision

Preserve the five-wave compiler and the established label crosswalks.
Apply the reviewed rule only to the two complete 10B sources. Check the
original keys and quoted answers before changing units. Keep raw-source
diagnostics independent of the served key.

## §6 Open questions for the human

The maintainer approved default Gram for these 84 on 29 December 2026
UTC. The remaining 442 flagged source quotes stay unresolved.

### Phase 3 — verification

The independent source replay found 75 and nine qualifying readings.
The 84 included 60 with an exactly equal gram quote. A simulation on
the 45,257 public records preserved all keys apart from the 84 units
and left all 90 item-by-wave medians of public metric rates unchanged.
