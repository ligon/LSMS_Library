# #2573 – Finding crop expenditures

I searched the source, tests, ledgers and commit history with Git and ripgrep
at `6c1f3c5ec6`. Thanks to Shivam Gupta (@shi1720) for the proposal in
[#2577](https://github.com/ligon/LSMS_Library/pull/2577).

## §1 Task

Make the country listings and live wave coverage agree with the existing
crop expenditure calculation. Keep the estimates and their inputs unchanged.

## §2 Existing machinery

| Symbol | Source at the starting revision | Contract and tests |
|---|---|---|
| `supports`, `listed` and `countries` | `crop_expenditures.py` lines 237–249 | The rules file selects countries. See `test_crop_expenditures.py`. |
| `serve` | `crop_expenditures.py` lines 1083–1085 | Reads plot inputs and cluster features. The household view can also use crop production. |
| `data_scheme`, `features` | `country.py` lines 4844–4878 | The latter delegates to the former. The list includes derived tables. |
| `__dir__` and `test_all_data_schemes` | `country.py` lines 13279–13316 | The interactive list and diagnostic both traverse the scheme. |
| `features` and `tables` | `catalog.py` line 221 and `cli.py` lines 866 and 873 | Catalogue and command line add the table separately. See `test_catalog.py` and `test_cli.py`. |
| `_DERIVED_SOURCE` and `_discover_countries_for_table` | `feature.py` lines 1228–1246 | A single source can identify the older derived tables. Crop expenditures require rules as well. |
| `wave_available_features` | `coverage_matrix.py` lines 581–587 | One set per wave supplies coverage and readiness. See `test_coverage_matrix.py`. |

## §3 Definitions in force

See [STANDING §3](STANDING.md), [#2395 §§9–10](2395-crop-expenditures.md)
and `lsms_library/data_info.yml` under Feature Vocabulary. The published
snapshot is a previous readiness run. Live coverage comes from the current
configuration.

## §4 Invariants

Apply [STANDING §4](STANDING.md). A calculated feature has no country
YAML registration, independent wave reader or stored result. Adding a
display name must never cause the diagnostic to build the feature as a
source. The vocabulary check counts source features declared by at least
three countries. Count each calculated feature in the derived set, including
one that requires a country rules file.

## §5 Reuse decision

Let the scheme supply the country listing once. Reuse the rules lookup
for live wave coverage after checking both required tables. Use the
existing public calculation for the diagnostic. Keep the vocabulary
threshold and the single-source discovery map intact.

## §6 Cache cost

Against `6c1f3c5ec6`, changing `Country.data_scheme` changed all 630 existing
country keys, 2,688 wave keys and 59 build fingerprints, as anticipated
in #2395. The 30 wave entries without keys and 38 country import
fingerprints stayed the same. Of the v0.21.0 keys, 152 country and 444
wave keys still matched development before this change. The maintainer
approved the rebuild cost on 28 December 2026. The next read rebuilds
the affected tables on demand. Source files stay in place.

## §7 Readiness

The live scan found ten declared rounds. Two separate cold checks
agreed on 150,886 input rows and 51,360 purchase rows across the three
countries. Comparing both country orders produced the same results.
The survey in Burkina Faso in 2014 lacks the required inputs. On
28 December the maintainer approved adding only these eleven cells to
`.coder/coverage/latest.csv`. The snapshot writer preserved the 3,168
previous entries byte for byte. The human review register is unchanged.
