# #1696 — preserve the Mali s16a operand proof through assembly

## Question and boundary

The leaf pilot at `ceb386f6e16d6919a7f84e915752871d2d0d1977` has a
private same-read Stata receipt for the Mali
2018–19 plot-feature and parcel-input operands. A public result must
not claim that a different wave, a Farm-level input, or a legacy
file supplied that proof. Preserve a validated receipt across the
ordinary default Country build, Mali's own inputs compiler, a warm
Country cache read, and singleton/pooled Feature. Leave
`fertilizer_rate`, public shape, key vocabulary, and default policy
untouched. Do not generalize the pilot to another country or wave.

## Existing machinery

See `STANDING.md` §§2–4 and `CLAUDE.md` (IO, DVC and cache coverage).
Use the sanctioned parquet writer and the normal per-wave result.
`Country._aggregate_wave_data` collects each result after per-wave
filter/normalization. `_restrict_to_waves` preserves attrs, so a
scope-sensitive proof is projected again during Country finalization.
`Feature._ATTRS_CARRIERS` is the existing bridge over cross-country
concat, but the general capture stores only the last result per
country even when several same-country fragments survive concatenation.
Use the same capture/reattach seam with per-frame custody for this
provenance only. Reuse modal shape selection and its retained frame
objects, including an unproved contributing fragment rather than
discarding it from the proof test. Do not change the existing
carriers or deduplicate the requested results.

`Mali/_/CONTENTS.org` and `data_scheme.yml` say parcel identity is
the household plus the explicit s16a field and parcel. The
independent s16b household records serve on `Farm-level` and the
2018–19 s16b area fields have no field or parcel identity. The country
Make rule for `plot_inputs` has its own active consolidator
`Mali/_/plot_inputs.py` which bypasses the framework concat. The
`plot_features` table has no separate country consolidator. Both
routes must avoid inheriting bare wave attrs after concatenation.

## Positive evidence

Only the exact tagged leaf, when received for the right role and
scope, may contribute an attestation. Required keyed scope and
role tokens travel with the digest, and it must be canonical lower
hex. No value or identity is looked up or reconstructed from the
currently available DVC pointer. Projection uses returned
`(country,t)` keys and the documented non-Farm-level restriction.
No guessed rows or joins. Mismatching source identities stay
separate. An opaque, dropped, empty, other-wave or Farm-only result
does not become receipt-bearing because another wave was admitted.

The ordered Country caller may replace a result at a repeated logical
wave. The receipt qualifier follows the actual last retained result,
including removal when that result is not a proved primary Wave.
The explicit compiler retains the existing concat and its uniqueness
check. It and the ordinary assembler reject promotion if a distinct
input also contributes an own-year parcel: a wrong-file year label
must not inherit the otherwise rightful leaf's receipt.

## Tests and limits

Verify exact code on made-up Wave parquets and two actual public
Country/Feature routes. Include all-wave to subset warm replay,
both operand roles, and a second country without a receipt.
Verify the explicit Mali Country compiler on generated managed
inputs, including other-wave control and pass-through rows.
Compare typed payload independently of metadata. Leave successful
leaf decoding qualification to the companion pilot and never touch
actual surveys. Measure whether a Country orchestrator edit
adds key cost to the already proposed framework rekey. No
production decision, branch/CI publication, new checksum policy,
or choice to enable automatic pairing.
