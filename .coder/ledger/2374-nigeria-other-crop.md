# 2374: Nigeria 2023-24 crop code 9996, "other (specify)"

- Machinery reused: `harmonize_food` in `Nigeria/_/categorical_mapping.org`, read by
  `_crop_labels()`; a crop code without a row fails the gate and its line is dropped.
- One row added: 9996 -> `Other Crop`, the label 9999 has had in the earlier rounds.
- Not `unknown_crop`: that is an unrecorded crop. No column asks for the crop's name,
  but on five of the 14 plots an "other unit" text holds one (listed in CONTENTS.org). Not read;
  whether to use them is an open question for the maintainer.
- Reported, not served: four 2010-11 harvest lines with a blank code, no name and a harvest.
- Evidence for every label: `Nigeria/_/CONTENTS.org`, GH #2374.
- Tests: `tests/test_gh2374_nigeria_other_crop.py`; `gh2374_other_crop` states the row for the
  #1537 comparison. Pinned 2024Q1 counts in the #1045 and #2179 tests rise by the 14 lines.
- Decided by the maintainer, 2026-12-23: the spelling `Other Crop` for 9996 and 9999; labels for
  2018-19 codes 9001-9012 (ten rows, table in CONTENTS.org); the three blank-code 2010-11 seed
  lines that name a tree are `Other Crop`, key
  `Nigeria::plot_inputs::seed-named-crop-blank-code` (it reads a blank code); cowpeas keep their price label.
- `2019Q1` cells of the ten rows are `---`: a quarter column maps one label to one name, and
  a second name for `Fresh Pepper` or `Yam--roots` would change `labels='2019Q1'`.
- GH #843's ruling C (an unlabelled code keeps its raw name) stands; no code uses it now.
- The same branch settles text points left by the #2367 review (price list notes, two ledgers).
