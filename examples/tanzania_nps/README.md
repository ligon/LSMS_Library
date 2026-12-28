# Tanzania NPS agriculture, 2008–09 through 2014–15

Use the original questionnaires for plot inputs, workers and output. Use the
[Uniform Panel Dataset (UPD)](https://microdata.worldbank.org/catalog/3814)
to check interview membership. The first four logical waves share a directory.
A wave name alone cannot select an original file.

With authorized library access, run the
[example](../tanzania_nps_agriculture.py) from the repository root.

```sh
python -m examples.tanzania_nps_agriculture
```

The command prints counts for the original rounds, ending with
[Refresh](https://microdata.worldbank.org/catalog/2862).
The functions return local DataFrames with the recorded codes. Use
`source()` for every round 4 input to the area and labor examples.
The [Extended](https://microdata.worldbank.org/catalog/3455) sample is a
separate choice. None of these calls adds rows to the existing country tables.

## A first check on 2014–15

```python
import lsms_library as ll
from examples.tanzania_nps_agriculture import (
    source, crop_areas, family_work, hired_work, interview_counts,
)

tz = ll.Country("Tanzania")
wave = tz["2014-15"]
plots = wave.sources.read(
    "Data/NPS-R4/ag_sec_3a.dta",
    checksum="b7abb29b9ab982ddd67494195ed21d25",
    columns=["y4_hhid", "plotnum", "occ", "ag3a_73"],
)
assert len(plots) == 5537

# The example pins the original release and adds a sample tag.
long = source(4, "3A")
extended = source(4, "3A", sample="Extended")
assert long.attrs["nps"]["study"] == 2862
assert extended.attrs["nps"]["study"] == 3455

upd = wave.sources.read(
    "Data/upd4_hh_a.dta", columns=["round", "r_hhid", "ha_07_1"],
    checksum="dd8133164050755f4e2e33d37f08daa3",
)
counts = interview_counts(4, long, upd, keys=["plotnum"])
assert counts["complete_matching_upd"] == counts["complete"] == 4275
assert interview_counts(4, extended, upd, keys=["plotnum"])["complete"] == 1359
```

All 23 Refresh files have the same 3,352 interview household keys.
The example pairs 22 of them with Extended files covering the other 989
households. It includes the additional Refresh U-2 file only. The library
uses the Extended U-2 file separately for `farm_participation`. Some households
have a questionnaire row without a plot. An empty Stata string can survive
`dropna()`. For membership use the original household ID, round and
UPD `ha_07_1` (1 Extended, 2 Refresh in round 4). A household may have several
UPD tracking lines because of later splits. Joining directly to those lines
would add **1,023** copies of the Extended long-rains plots.

## Work, planted area and harvest

```python
workers = family_work(4, long, source(4, "1"), section="3A")
tasks = hired_work(4, long, section="3A")
assert tasks.loc[tasks.hire_code.eq(1), "source_row"].nunique() == 1451

# Short rains cover continuing plots and plots newly listed in 2B.
short = crop_areas(
    4, source(4, "4B"), source(4, "2A"), section="4B", plots_2b=source(4, "2B"),
)
assert short.complete_crop_key.sum() == 1287
assert short.planted_ha.count() == 1284
assert interview_counts(4, short, upd, keys=["plotnum", "zaocode"])["complete_matching_upd"] == 1287
output = short[[
    "y4_hhid", "plotnum", "zaocode", "occ", "source_row",
    "reported_plot_acres", "gps_plot_acres", "gps_measured_code",
    "gps_reason_code", "planted_share", "planted_ha", "harvest_code",
    "harvested_acres", "harvest_kg", "harvest_value_tsh",
]]
```

Use each table at its own level. Family slots retain age and sex where one
roster member matches. Days belong to the worker and task. Typical hours
describe the task and repeat across slots. Hired labor has group days and
one total wage per task. A blank slot, a negative gate, a reported zero and
a conflict remain distinguishable. A plot can have multiple crops and a
crop can have repeated lines. Summing a plot's labor after joining every crop
would count it several times.

The derived tables retain sample and study columns as well as the primary
section tag. For a round 4 table without a tag or sample column, pass
`sample="Refresh"` or `sample="Extended"` to `interview_counts`. Keep mixed
samples separate even if they share all column names.

The planted-area estimate uses the farmer's positive plot acres and a
consistent planted share. One acre is 0.40468564224 hectares. Intercropped
shares may overlap. Harvested area and GPS acreage stay separate. A missing
share, contradictory response or missing plot match leaves the estimate
unknown. A missing harvest report alone cannot establish zero production.

## Purchased inputs, sales and dates

```python
# Keep each quantity with its own unit, including purchased seed (10c).
seed = source(4, "4A", columns=[
    "y4_hhid", "plotnum", "zaocode", "occ",
    "ag4a_10_1", "ag4a_10_2", "ag4a_10a_1", "ag4a_10a_2",
    "ag4a_10c_1", "ag4a_10c_2", "ag4a_12", "ag4a_13a",
])
inputs = long[[
    "y4_hhid", "plotnum", "occ",
    "ag3a_41", "ag3a_42", "ag3a_43", "ag3a_44", "ag3a_45",
    "ag3a_47", "ag3a_49", "ag3a_51", "ag3a_54", "ag3a_56", "ag3a_58",
    "ag3a_60", "ag3a_62_1", "ag3a_62_2", "ag3a_63",
    "ag3a_65a", "ag3a_65b_1", "ag3a_65b_2", "ag3a_65c",
]]
sales = source(4, "5A", columns=[
    "y4_hhid", "zaocode", "occ", "ag5a_01", "ag5a_02", "ag5a_03",
])
# The short-rains year can disagree between the filter and plot sections.
calendar = source(4, "filter", columns=["y4_hhid", "ag2a_11"])
shared_year = long[["y4_hhid", "plotnum", "ag3a_75"]]
additional_year = source(4, "3B", columns=["y4_hhid", "plotnum", "ag3b_76"])
```

Section 5 gives household–crop sales, including the sale gate, kg sold and
receipts in Tanzanian shillings. Section 4 gives estimated harvest value by
plot and crop. Seed use, carry-over and purchases can use different units.
Keep fertilizer used separate from fertilizer purchased. See the
[field guide](fields.md) for every round, instrument links, reference years,
manager slots, input questions, perennial recall, units and unresolved cases.

## How to read the coverage reports

* [Members](members.tsv) lists each path, study number, checksum and frame
  dimensions. The four original releases contribute 115 members, including
  eight geovariable files and the three household filter pages added for
  GH #2211. Another 22 are from Extended. The
  [source record](../../lsms_library/countries/Tanzania/2008-15/Documentation/SOURCE.org)
  documents the archives and selection.
* [Interview links](coverage.tsv) checks all 137 files. The proposed keys
  test completeness and repetition. `excess_above_first` counts additional
  complete rows sharing those keys. `complete_matching_upd` counts complete
  rows whose household belongs to the same interview sample.
  `excess_tracking_line_joins` counts extra copies from an uncollapsed UPD
  join. Preserve unmatched rows, source order and `occ` where available.
  For example, `source(3, "hh_filters")` returns 5,010 original household
  records from section U-2. These include the two old identifiers that
  `farm_participation` corrects for comparison with the UPD. As recorded,
  5,008 identifiers match. For round 2 use the same section name to read
  V-2. For round 4 this section in the example covers Refresh only.
* [Season counts](seasons.tsv) covers both seasons in five samples. Raw
  counts include blanks. Other counts require the keys for the relevant
  section. A family pair has a reported worker code and days. A linked pair
  also has one roster match, age and sex. Each hire measure counts affirmative
  plots once, across tasks. Harvest kg and value count nonblank answers
  independently. `sales_rows` includes respondents who did not sell.

These unweighted counts describe all released rows before analysis-sample
selection. All codes, including suspect ones, remain in the source files.
The [tests](../../tests/test_gh2097_tanzania_nps_agriculture.py) check the
pinned releases offline and reproduce the season counts with authorized access.
