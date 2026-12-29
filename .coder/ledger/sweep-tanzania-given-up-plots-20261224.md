# Tanzania: plots given up in nb_plots and Certificate (GH #2427, follow-ups)

On 6b3753da4 (PR #2445). Findings and counts: `Tanzania/_/CONTENTS.org`, last entry.

- `nb_plots`: no row, not 0, for a household whose every plot was given up. Same contract as
  `farm_level_excluded`; disclosed in `attrs['given_up_excluded']`, written only when a plot is left out.
- `farm_size`, `yield_kg`, `fertilizer_rate` filter `Area > 0`; the 951 have none. Not changed.
- `Certificate` is corrected in `tanzania_nps_plots.modern_plot_features`; `tanzania.py` is pinned by
  test oracles. Only rows with `StillHeld` False and all three title answers blank.
- Left for a ruling: 275 (2019-20) and 10 (2020-21) rows whose False comes from a blank acquisition.
