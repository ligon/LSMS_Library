# Nigeria planting observations, issue 2575

Search tier was Git and ripgrep at development `6c1f3c5ec`. GitNexus was unavailable.
Inherits [STANDING.md](STANDING.md). Paths below use `Nigeria/_/` for the
country configuration directory.

## §1 Task

Serve `plantings` from the five post-planting crop rosters and the two
post-harvest dry-season planting modules of GHS-Panel. Include crops that
do not appear in `crop_production`. Keep crop and tree answers separate.

## §2 Existing machinery

| Source | Use and verification |
|---|---|
| `Nigeria/_/nigeria.py:599,613` | `PP_QUARTER` and `PH_QUARTER` assign distinct visits. The #2211 farm participation tests cover both. |
| `nigeria.py:766–776,1051–1087` | `_crop_labels_from_anywhere`, `_crop_line_keys` and `_crop_line_observations` use `harmonize_food`, `format_id` and the native line number or crop code. See `test_gh1433_nigeria_crop_lines.py` and `test_gh2351_nigeria_seed_lines.py`. |
| `Nigeria/_/crop_production.py:129–204` | Stand and field percentage join to **harvest** rows. Issues 1045 and 2179 test that join. It leaves out planting-only crops and takes the first answer on repeated early stand keys. |
| `nigeria.py:1996` and `Nigeria/_/plot_inputs.py` | Seed lines require seed evidence. Tests for 2252, 2273 and 2351. An early seed line and a planting line with the same number can name different crops. |
| `nigeria.py:3049–3084` | `_AREA_UNIT_LABEL`, `_AREA_UNIT_TO_HA` and `derive_plot_area`. Issue 1518 tests the estimate branch and ceiling, and shows why code 8 depends on the card. |
| `lsms_library/local_tools.py:3601,4021,4042,4537` | `code_label_map`, `source_fingerprint`, literal sidecar scan and `country_script_output`. Tests for categorical mapping resolution and issues 1288 and 1831. |
| [Uganda ledger](2293-uganda-plantings.md) | Existing table, occurrence coordinates and recoverable omissions. See `test_gh2293_uganda_plantings.py`. |

## §3 Definitions

[STANDING.md §3](STANDING.md) and `lsms_library/data_info.yml:47–62,209,3916–3946`
define the index `(t, v, i, plot_id, j, season, planting_obs)`. A whole-plot answer
is “The planted area of the whole PLOT at this visit, in HECTARES”. Nigeria
does not ask that question. Field percentages are “as recorded and never
renormalised”. See `Nigeria/_/CONTENTS.org:3916–3989`. At the last visit,
`s11fq2` records the crop type and `s11fq4` the stand.

## §4 Invariants

Follow [STANDING.md §4](STANDING.md) and `AGENTS.md` on cluster identity,
the script path and derived values. Never filter crops by harvest, plot area
or seed use. Each visit uses its own household and plot key. A planting line
can have a missing crop code or repeat a served label. The identity of a
numbered line does not persist across forms or visits. Early tree coverage
asks about trees on the plot. It is neither an allocation to that crop nor
the answer to the later percentage question.

## §5 Reuse decisions

* Reuse the country quarters, native crop coordinates and crop mapping. Use
  the ordinary country compiler with literal source paths, a private output
  and the standard sample lookup. No Makefile or framework changes.
* Add a country script. A one-file projection cannot pair 11F and 11G on
  line and code, retain disagreements or expand A1's seven crop positions.
  Preserve the original screen, method, code, units and reported areas.
  Recover dry-season screens without a planting through the source accessor.
* Reuse Nigeria's physical area conversions and its 1,000 ha ceiling with
  no device reading. Report large-area and withholding decisions on the
  row alongside both operands. Never multiply a share by plot area.
* Use `categorical_mapping.org` for stand labels. Preserve the field and tree
  percentages separately. No changes to the existing harvest interpretation.

## §6 Decisions

On 28 December 2026 the maintainer approved 63,284 planting lines, including
1,273 at the first two dry-season visits. Keep and flag disagreements, leave
the nine Other stand answers unclassified and preserve all original area
answers. Flag 52 direct conversions above 100 ha, withholding only the 20
above 1,000 ha. Earlier planting months remain outside this task (#1955).
There are no outstanding crop or area choices for Nigeria.
