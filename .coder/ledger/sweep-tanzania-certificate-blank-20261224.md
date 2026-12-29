# Tanzania: Certificate NA where the release does not say (GH #2427)

Branch `sweep/tanzania-certificate-blank-20261224`, on #2450 (`97ed4b869`).

- Reuses `tanzania_nps_plots.modern_plot_features`; `certificate_unknown` replaces the
  test on plots given up only. `tanzania.py` (`plot_features_for_wave`) is not edited: its
  text is pinned by the #905 / #1119 oracles.
- (a) acquisition and both title questions blank: 275 rows of 2019-20, 10 of 2020-21.
- (b) land allocated by the village council, 2020-21 (`CERTIFICATE_UNANSWERED`): 187 long
  and 33 short rains rows. 28a is blank; 28d is answered on all 220 (48 name a document of
  types 1 to 5). Whether those 48 should be True was put to the maintainer on 2026-12-24.
- Review notes of #2450: zeros from `nb_plots` need `sample().reorder_levels(['t', 'i'])`;
  the same advice corrected in `gross_crop_revenue` and `asset_index`; `StillHeld` as text
  is read, and an unknown word raises.
- GitNexus was not available; call sites were swept with `rg`. No transform reads
  `Certificate`.
