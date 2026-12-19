# GH #1460 - admit real land keys and finite areas in yield_kg

Reuse `yield_kg`, `harvest_kg`, `_area_on_harvest_rounds` and the definitions
in `STANDING.md` sections 3 and 4, `CLAUDE.md`, and `data_info.yml`'s
`plot_id` and canonical `plot_features.Area`. See the existing
`1696-finite-fertilizer-denominator.md` for the analogous independent
fertilizer-rate guard. Do not change that transform or `harvest_kg` here.

`Farm-level` describes a household observation, not an area key. It can
carry independently useful kilos or sales. Preserve the existing harvest
conversion/disclosure first, then refuse that sentinel as either land
operand. `harvest_kg` already excludes and counts crop-side `unknown_plot`.
Also refuse an area-side `unknown_plot`, since trimming at its first
underscore can otherwise give a real plot named `unknown` a false area.
Neither check infers the meaning of any null or unrecognized plot ID.

Keep raw `area_t` validation on the full supplied shape before area
eligibility filtering. In particular, still refuse a supplied target
round and two source rounds mapped to the same target. Keep country
identity, local literal and legacy routes, Uganda's prefix inverse, held
Benin/Guinea-Bissau/Togo scope, and all harvest and area factors unchanged.
A nonfinite total area cannot be divided into a rate. Preserve the full
sum (do not drop infinite members and promote the remainder) and mask
it before division, after the same genuine land-join diagnostics.

Test malformed paired sentinels and one-sided area aliasing without
stale attrs, an anonymous typed empty, nonfinite/overflow groups with
unchanged finite neighbors, two PP/PH checks and harvest pre-join
provenance. No native records, new area unit policy, newly admitted held
country, `harvest_kg` change, or automatic fertilizer recovery follows.

On exact local 277e, the 24 initial generated cases fail before the change.
The corrected candidate passes the nine yield/land/crop test modules (281
passes, four source-gated skips), including the new pre-land disclosure
control. That is generated and source-free evidence, not a native-area
measurement or a change to held country dispositions.
