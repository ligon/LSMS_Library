# Prior art for #2574 — market-level price fits

## §1 Task

Keep the cluster as the market in the guide’s food ladder. Determine where
the hierarchical Capéau–Dercon (HCD) operation consumes memory and make the
example usable with both mass and volume in the source. Preserve the fitted
model, the native reports and the existing public interfaces.

## §2 Existing machinery

Git history and ripgrep at `6c1f3c5ec`. GitNexus unavailable. Paths in this
table are under `lsms_library/metrology/`. See also `metrology-hierarchy.md`,
`metrology-spatial-prices.md` and `metrology-inference.md`.

| Path | Work to reuse | Tests |
|---|---|---|
| `_hierarchical.py:95–189,248–304` | Order local effects before shared effects. Solve constrained normal equations and check the residual and weak penalties. | `test_hierarchical_capeau_dercon.py`, `test_metrology_spatial_prices.py` |
| `_capeau_dercon.py:160–205,250–296` | Share component support and report counts. Compute prices, package equivalents and their uncertainty. | `test_metrology_sales.py` |
| `_fit_food.py:157,562–697` | Resolve dimensions and training eligibility. Prepare prices, conversions and native evidence. | `test_gh2016_metrology_provenance.py` |
| `__init__.py:171–246,329–394`, `_frames.py:11–19` and `_contract.py:99–149,174–224` | Validate and freeze catalogues and reports, check units, restore measurements and encode canonical JSON. | `test_metrology_reader.py` |
| `_inference.py:47–156` | Match a fit to the exact live inputs. Apply the first available estimate per eligible report. | `test_metrology_inference.py` |
| `_capeau_dercon.py:_collect` and `__init__.py:_lookup` | Collect every requested unit in each price cell, including those without training observations. Resolve each report by its full key. | `test_metrology_market_support.py` |
| `_contract.py:metric_overlap,with_anchors` | Require consistent prices per metric unit and validate joint prices, errors and covariances. | `test_metrology_reader.py` |
| `_food.py:122–163,217–288` and `../country.py:12295–12309` | Keep a saved fit and its ID separate from a live ladder. | `test_food_iu_api.py` |

## §3 Definitions

Use `STANDING.md` §§3–4, `AGENTS.md` §“sample() and Cluster Identity” and
`lsms_library/data_info.yml` for `food_acquired`. The sampling cluster `v`
is the market chosen by the caller. Its meaning can change over time.
`_food_iu.py:112–151` separates stated litres from kilograms. See
`Tanzania/_/CONTENTS.org:2333–2353` for the alternate 2020–21 units and
`Uganda/_/CONTENTS.org:1543–1549` for oil sachets. Malawi retains panel
baseline clusters for movers and distinguishes cross-section clusters
since 2016 (`Malawi/_/CONTENTS.org:825–865`).

## §4 Invariants

Keep fits separate by country, item, form, currency and dimension. Preserve
the price and package penalties, incidence restrictions, fold assignment,
anchor checks, acquisition keys and refusal to infer density. Retain saved
fit identity and all support lists. The live ladder has no saved fit ID
(`metrology/__init__.py:410`). Keep third-party callbacks on the entire
eligible frame and check their returned evidence against the source.

## §5 Reuse

The prior report in `metrology-hierarchy.md:82–86` identifies support
repetition in the saved format. Separate the cost of the solve from that
of encoding and decoding the lists for every estimate. The guide's original
penalties and forced kilogram target give these measurements for all waves.
Count the canonical bytes once for each distinct list and multiply by its
occurrences. Stop before building the full string.

| Country | Systems | Largest order | Total solve time (s) | Support arrays alone (MiB) |
|---|---:|---:|---:|---:|
| Tanzania | 83 | 3,583 | 0.11 | 4,361 |
| Uganda | 123 | 26,011 | 0.53 | 21,695 |

Keep the geographic elimination order and the numerical checks. Reuse
the existing independent-component union and validate shared immutable
support once per table. The existing JSON serializer emits each tuple in
full. Use a private dictionary of support tuples for the in-memory fit.
For a saved file or its ID, encode the original rows incrementally with
`_canonical` and reuse the encoded lists. The live ladder needs just the
original evidence, currency, unit, equivalent, uncertainty and method.
Keep the matching checks in `_from_fit`. Public measurements and saved
providers still include the ID.

On a further all-wave check with automatic dimensions, Malawi exhausted
an 11,500 MiB address limit during catalogue generation. Counting each
row and immediately releasing it let all 149 systems run in 1.71 seconds
with a peak process RSS of 1,982 MiB. Of 7,543,444 conversion cells only
362,056 are needed by the reports. Keep all 223,537 prices. In the live
ladder, when the fitter is exactly CD or HCD (including keyword partials),
keep just the conversions named in `_collect` before donor screening.
Include even the unpriced and held-out targets. Run the same numerical
checks on the other units. An arbitrary callback may keep its fit, so
preserve the full catalogue there as well as in every direct call. Use the
same scalar checks on omitted predicted prices. A nonzero subnormal can
fail the metric or equivalent price consistency test after rounding.

## §6 Open questions

None. Use the existing automatic dimension rule in the guide and keep the
live restriction to mass inference. A direct fit to mixed dimensions still
rejects a forced kilogram target.

### Phase 3 — verification

- `_conversion`, `_estimate_block`, `_extent`, `reference` — OK (§§3–5).
  Component membership, support order and count checks remain in force.
- `_snapshot._columns`, `freeze`, `expand`, `archive`, `Metrology.from_tables`,
  `_document`, `fit_id`, `manifest`, `save`, `_read` — OK (§§4–5).
  `test_metrology_market_support.py` checks v1 bytes, the ID, detached
  queries, mutable supplier input and shared tuples with quoted Unicode IDs.
- `measurements`, `_measurements`, `_from_fit` — OK (§§3–5). The same test
  exercises the live example with a litre and checks that it needs no
  archive. The reader tests cover validation and the inference tests
  reject fits with a different or incomplete source.
- `_LADDER_FITTERS`, `_call`, `_ForLadder`, `fit_food`, `estimate` and
  `_estimate_block` — OK (§§4–5). Compare both paths on the same evidence,
  aliases, missing keys, holdouts and partial arguments. Check exact
  agreement on each target and its uncertainty. Verify that a custom
  partial can still save the complete model.
- `check_metric`, `check_anchor`, `metric_overlap` and `with_anchors` —
  check an overflowing tonne price and two subnormal positive prices
  outside the requested cells (§§4–5).
