# Prior-Art Ledger — Tanzania Round 3 household geovariables (#449)

**Search tier used** — ripgrep and git at `5d46293a5`. Read Tanzania
`CONTENTS.org` including the open entries and their logs. See especially
the #449 coverage entry, the #114 backcasting note and the #2097 evidence.

## §1 Task, restated

Apply the two published Round 3 household-number corrections to the
WB2252 household geovariables member. Mark both changes at the original
`(t, i)` grain before the normal household-ID walk. Keep the WB1050 choice,
plot members, coordinate exclusion, cover checks and W1–W3 scope.

## §2 Existing machinery

Paths in the first three rows are relative to `lsms_library/countries/Tanzania/_/`.

| Symbol | File | Role and checks | Decision |
|---|---|---|---|
| `derive_corrected_y3_hhid` | `tanzania_nps_plots.py:103` | The two NBS corrections. Tested in `test_gh2097_tanzania_nps_plot_features.py` | Reuse |
| `extract_native`, `bridge_native`, `read_and_bridge`, `_serving_fields` | `tanzania_geovariables.py:117–323` | Project pinned sources and admit unambiguous same-round keys. Both #449 test modules cover these paths | Extend |
| `inputs_y3_hhid_correction` | `tanzania_nps_plots.py:983`, `derivations.yml:307` | Retain recorded household numbers alongside corrected plot keys | Reuse the audit pattern at household grain |
| `Country.derivation_inputs` | `lsms_library/country.py:4725` | Walk raw household keys once, using the same committed map as served data | Reuse |

The two 2008-15 geovariable scripts call the common builder. Tests and
the scripts are the bridge's only direct consumers. See also
`449-tanzania-official-bridge.md`, `449-tanzania-geovars-reconstruction.md`
and `2425-tanzania-missing-links.md`.

## §3 Definitions and conventions in force

- `STANDING.md` §3, `lsms_library/data_info.yml`, Tanzania
  `_/data_scheme.yml` lines 5–6 and 67–84, and #449 in the country notes.
- NPS UPD Basic Information Document, pp. 12 and 14. Use the interviewed
  household key in its round. Apply only the two published changes.
  The maintainer approved these for the household table on 2026-12-27.
- The earlier permission for agricultural plots (#2097) is separate.
  The two household rows share one table-specific provenance key.

## §4 Invariants and assumptions

Inherit `STANDING.md` §4. The independent projection of the two covers
found 5,008 common and two corrected keys. The predecessor references
pair the two differences uniquely. Both pairings match p. 14. Member
slots agree on both corrected rosters and neither crossed pairing.
UPHI lines do not establish predecessor identity. No panel links change.

Keep source and cover byte checks. The production reader projects after
decoding its verified snapshot. Independent checks select only the allowed
fields at decode. Exclude coordinates, EA, weights and sample clusters.
Refuse malformed keys, duplicates, collisions and missing destinations.
Keep the 47 keyless W3 plot lines out. Preserve the exact original rows
and missingness of all previously served measurements.

## §5 Reuse decision

Use the existing correction function only on W3 household rows. Retain
the source positions privately. Register the sparse derivation and expose
only its recorded household field and source member at `(t, i)` through
the normal input reader. The plot reader has a different grain and files.

## §6 Open questions for the human

None for the two corrections. The W1 visit universe, construction manifest
and W2 revision provenance remain open under #449.

### Phase 3 — verification

- `bridge_native` and `BridgeResult.corrected_positions` — OK (§§2–4).
  Reuse `derive_corrected_y3_hhid` on W3 household keys. No plot or
  earlier-wave substitution. The published replacements are checked
  against the same-round cover, its committed map and the native keys.
  Repeated cover membership never duplicates an observation.
- `_serving_fields` and `inputs_y3_hhid_correction` — OK (§§3–5). The
  `Tanzania::household_geovariables::y3-hhid-upd-correction` marker is
  confined to the two restored rows. Both input keys join after one
  ID walk, matching levels by name. Existing malformed, duplicate and
  unmatched cases and the separate plot bridge remain covered by the
  two #449 suites. The focused source-free selection passed 136 tests.
- Native comparison at `6c7716e38` — OK (§4). An independent projection
  selected only the keys and allowed fields at decode. The API reader
  selected the same fields after decoding its sealed snapshot. Cold
  Country, Feature and Make each matched all 11,895 household and 10,992
  plot rows by key and field, including null masks. The W2 plot
  distance is stored as text. All 4,724 values agreed exactly after
  numeric conversion. All 11,895 households joined the sample. The 47
  excluded W3 plot lines had blank keys and no projected values.
  Warm reads preserved the country parquet and the values. Requests
  for W4 or later yielded no rows.
- Cache scope — OK (§4). Only Tanzania changed, in 30 of 601 table
  hashes and 180 of 2,578 wave hashes. All 56 build transform and
  38 framework import fingerprints matched development.
