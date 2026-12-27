# Prior-Art Ledger — Malawi 2016–17 IHPS district code 210 (#1577)

Searched Git and ripgrep at `5d46293a5` (no GitNexus). Paths beginning
with `M` are relative to `lsms_library/countries/Malawi`. The same alias
appears on the v0.21.0 release tree and on development.

## §1 Task

Restore the city label for the panel cover's district code 210 in both
`sample` and `cluster_features` under the 2026-12-27 ruling. Measure changes
in geography and in optional district-based food valuations. Preserve
strata, identifiers, reported amounts and estimator settings.

## §2 Existing machinery

| Symbol or source at base | Role and evidence | Decision |
|---|---|---|
| `M/_/categorical_mapping.org:459` | Country district spellings (#217). Commit `1891baaae` treats Lilongewe as the non-city spelling. | Change one label |
| `M/2016-17/_/data_info.yml:44,51,135` | Shared district source. Both geography columns use the country mapping. The intermediate strata alias is superseded for IHPS. | Reuse both paths |
| `M/2016-17/_/mapping.py:35,165` | The panel stratum comes from the 2013 draw EA. The cluster hook handles location status (#1260). Covered by `test_gh1577_malawi_ihps_carried_strata.py` and `test_gh1742_malawi_cluster_empty_digest.py`. | Preserve |
| `lsms_library/country.py:5113,5727` | District lookup for valuation and categorical mapping | Use without changes |
| `lsms_library/food_audit.py:413`, `lsms_library/transformations.py:3768,4915,11779` | Support, optional estimated food expenditures and generic median valuation. See `test_gh2085_current_area_support.py`. | Verify district exposure |

## §3 Definitions and conventions

See `STANDING.md` §3, `CLAUDE.md`, `lsms_library/data_info.yml` and
`1577-malawi-strata-source-audit.md` on the 29-to-28 collapse. The held
panel is study 3819 v06 (see `M/2016-17/Documentation/SOURCE.org`).
`ihps_2016_bid_updated_final.pdf` p. 34 distinguishes Lilongwe Non-City
206 from Lilongwe City 210. The code on `Panel/hh_mod_a_filt_16.dta`
is corroborated by `hh_a01` on the linked IHS3 full-sample cover and by
IHS4's cross-section. See `M/_/CONTENTS.org` on #2085 and #2369.

## §4 Invariants

Follow `STANDING.md` §4. Preserve #1136 component identities, including
the cross-section cluster namespace, the six carried IHPS strata, all
weights, Region, the 2004 combined district, separate 2004 strata and
2010 spelling normalization. Record no household or cluster keys.
Geography can affect prices for recipients outside the corrected EAs.

## §5 Reuse decision

The nine held covers use the anomalous spelling only in IHPS 2016.
Keep the shared table, leaving the separate non-city alias and the
combined source labels unchanged. No join, fallback or new geography.

## §6 Open questions

The released code and EA agree with the baseline on all 2,508 interviews.
Current residence and movement cannot be inferred from that agreement.
A producer clarification of current geography would be separate work.

### Phase 3 — verification

- Used fresh isolated country roots at `5d46293a5` and `7614225f2`.
  The held panel release, codebook and linked IHS3 cover support
  changing 317 sample and 12 cluster District values. In 2016–17,
  Lilongwe and Lilongwe City household counts change from 1,157 and
  576 to 840 and 893. Cluster counts change from 57 and 36 to 45 and
  48. The 265 panel interviews with code 206 stay Lilongwe.
- Checked all 71,954 sample and 4,042 cluster records by key, projecting
  both districts in both directions. No other field changes. In IHS2,
  1,680 of 11,280 stratum spellings still change in three categories.
  In IHS3, 1,149 of 12,271 district spellings still change. All six
  carried IHPS strata and their memberships remain intact.
- The original 38,866 crop rows match exactly. Optional district crop
  valuations can change beyond the relabelled interviews. At threshold
  ten, 627 estimated amounts change by crop group, 247 by crop and
  harvest condition and 398 using sale condition for donors instead.
- Matching 245,452 food acquisitions and 179,035 reported expenditure
  rows have new District market labels on 8,495 and 7,676 rows. Reported
  amounts match exactly. In the native-unit median example, 1,701 of
  64,102 imputed amounts change, a net +274,980.08 nominal MWK for 956
  households. The net effect holds under all three default national
  sensitivity cutoffs. District support changes on 54 lines and Region
  support on none. Purchase-gap median alone changes three estimates
  (−491.67 MWK) and both options together change 1,704 (+274,488.41 MWK).
- Cold and warm Country and singleton Feature reads agree across all
  dates and columns. The shared country mapping changes 30 Malawi
  country and 180 Malawi wave fingerprints. No other country, shared
  build or import fingerprint changes.
- `python -m pytest -n 1 --dist=loadfile --timeout=1200 --timeout-method=thread`
  on the Malawi #1577 files, #1136, #1742, #1275 cluster, #323, #2369
  and #2085 gave 112 passes. No full suite on this branch.
