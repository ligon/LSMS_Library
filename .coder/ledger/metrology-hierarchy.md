# Prior-Art Ledger — hierarchical Capéau–Dercon

**Search tier used** — ripgrep and Git at the PR base 05f3ea86f. GitNexus unavailable.
Inherit STANDING.md and the metrology-iu and sweep-metrology-20261218 ledgers.

## §1 Task, restated

Fit an optional Metrology supplier to native food_acquired purchase reports.
Keep prices free in each observed market and period. Pool log unit equivalents
over nested places and over time, allowing differences at each level. Use the
actual incidence of unit, place and period, including gaps. Check the gains
against existing scopes on independent reports.

## §2 Existing machinery

Paths below are relative to lsms_library/ unless stated otherwise.

| Symbol | Path and line at base | Role and tests | Decision |
| --- | --- | --- | --- |
| Metrology.capeau_dercon, fit_food | metrology/__init__.py:345, metrology/_fit_food.py:111 | Native keys, dimensions, dependency groups, evidence and report mapping. test_food_iu_api.py | Reuse preparation, keep existing entry point |
| explicit_unit, _Reports | _food_iu.py:113,154 | Stated sizes, ambiguity and admission vetoes. test_food_iu_ladder.py | Reuse |
| estimate, _estimate_block, _Reports | metrology/_capeau_dercon.py:257,203,46 | Admission, block separation, fixed offsets, grouped moments. test_capeau_dercon.py | Share with new supplier |
| _components, _solve, _conversion | metrology/_capeau_dercon.py:59,105,159 | Connected scale, dense grouped OLS, exact and inferred catalogues. test_capeau_dercon.py | Reuse components and reporting, keep OLS for original scopes |
| Metrology.from_tables, measurements, reference | metrology/__init__.py:122,263, metrology/_contract.py:176 | Pinned fit, price and volume evidence, independent checks. test_metrology_reader.py, test_metrology_provider.py | Reuse |
| _fwl_slope | repo slurm_logs/price_sources/common.py:193 | Dense single slope with external Metrics_Miscellany, HC3 and a research self-test | Different estimand and dependencies, see §5 |

## §3 Definitions and conventions in force

- STANDING.md §§3–4 and lsms_library/data_info.yml:2–5,93–107. For visits
  see docs/guide/metrology.md, “Fit prices and unit equivalents”.
- Capéau and Dercon (2006), [eq. (8)](https://doi.org/10.1093/jae/eji028)
  and metrology/_capeau_dercon.py:1–9,24–30. The log unit effect enters
  with a plus sign. Standard units enter as known log offsets.
- The reference and measurement fields in docs/api/metrology.md and
  metrology/_contract.py:13–42,157–173. See metrology-iu.md §4.

## §4 Invariants and assumptions

- STANDING.md §4 applies. Fit after reading, preserve the survey reports,
  caches, other estimators and pinned results. A positive bill and count
  must belong to the same eligible purchase. Hold out whole dependency
  groups before estimating or selecting a model.
- Keep the country, good, form, stage, standard unit and currency blocks
  separate. A period ID identifies one round within country. A market needs
  a stable geographic path. An absent price cell supplies no evidence.
- Only an admitted metric report can anchor the level of its connected
  component. An unanchored component can still price a native package.
  Report equivalents separately from physical measurements. Preserve
  counts of reports and anchors. Classical OLS errors do not apply to shrinkage.

## §5 Reuse decision

| Quantity | Decision | Reason |
| --- | --- | --- |
| Food sample, offsets, counts, support, saved fit and read path | Reuse §2 | Preserve the v1 contract and comparability with equation (8) |
| Fixed prices and unit deviations | New constrained fit | Existing independent or fully shared effects cannot express continuous pooling. A weighted FWL projection removes the observed price indicators from both sides. The research slope helper cannot handle grouped weights, ridge or simultaneous restrictions. |
| Sparse factorization | Reuse SciPy with geographic elimination order | Eliminate deepest effects, their single-place constraints and then their sibling constraints before their parents. Early elimination of shared nodes produces many nonzero entries between otherwise separate markets. |
| Penalty selection | New grouped cross-validation, reusing §2 dependency labels | Score held-out metric purchases, masked cell prices or within-cell unit contrasts. Keep individual log errors for medians and unscaled MAD (SciPy). Grouped moments suffice only for squared loss on individual bills. All scores are invariant to a common price change in a cell. |
| Panel check | Reuse EthiopiaRHS native purchases and cluster_features | See EthiopiaRHS/_/CONTENTS.org:475–491,1226–1288,1473–1486 on stable geography, "Other" and uncertain codes. A method diagnostic cannot certify the underlying survey. |

## §6 Open questions for the human

No blocking question. Geographic meaning and the stability of codes depend on
the survey. Require an explicit hierarchy for intermediate levels and describe
the normalization over observed support. Physical interpretation still needs
independent weight or volume evidence.

### Phase 3 — verification

Repeated the symbol and formula searches with ripgrep and Git. The existing
price comparisons use dense fixed effects. There is no other constrained
unit regression or grouped Metrology selector on this branch.

| Symbols checked | Verdict and evidence |
| --- | --- |
| `_price_node`, `_observation`, `_collect`, `_fit_components`, `_estimate_block`, `estimate`, `_Solution.equivalent`, `_conversion` | **OK (anchored on §§2–4).** Factored out the original grouping and offsets. The four original scopes on fictional purchases with and without a holdout and on ERHS maize retained all 12 baseline fit IDs. |
| `hierarchical_capeau_dercon`, `fit_food`, `_locations`, `Hierarchy`, `_penalties` | **OK (anchored on §§2–5).** Checked aligned geography, nonunique district names, unstable paths, separate country and dimension blocks, whole-group holdout, saved identity, ordinary and inferred IU views. |
| `_terms`, `_restrictions`, `_incidence`, `_elimination_order`, `_ridge`, `_solve`, `_Fit` | **OK (anchored on §§3–5).** Hand-reduced joint regression with unequal replication, a disconnected edge and a missing pair. Separate dense SVD checks imposed all constraints including redundant rows on 240 random panels. Maximum log difference across 10,586 coefficients below 3e-13. |
| `_splits`, `_validation`, `_errors`, `_scores`, `Hierarchy.fit` | **OK (anchored on §§4–5).** Independent per-fold fits recover the scores. Holding out metric buyers by cell gives each target one error. A 37-fold bill change in one cell leaves size estimates and selection unchanged. |
| Guide, API reference and `bench/research/metrology_panel.py` | **OK (anchored on §§1–5).** Strict API audit, original example, guide example and aggregate panel checks. No change to country loaders, cache schemas or the default ladder. |

The ordering benchmark used 1,000 markets in 100 districts and 10 regions,
four periods, two packages and a metric anchor in three quarters of the
2,857 observed cells. On one BLAS thread the sparse solve fell from 7.48 to
0.22 s and process peak memory from 955 to 329 MiB. This measures the solver.
The v1 catalogues still repeat support lists for each target.

### Pilot — selecting on errors in log units

Run `PYTHONPATH=. python bench/research/metrology_panel.py` with survey
access. Source is the [Ethiopian Rural Household Surveys, IFPRI / AAU /
CSAE](https://doi.org/10.7910/DVN/T8G8IV). This is a method check on one
good. The panel is purposive, with unit-code caveats documented in §5.
No human coverage endorsement is implied.

Maize in 1994a, 1994b and 1995 yielded 812 positive pairs. Two lacked
location and four used code 31. The remaining 806 reports cover 561
households and 47 of 51 possible village-rounds. Local equation (8)
anchored 33 prices, sharing sizes within village over time anchored 43,
and country pooling and the hierarchy each anchored 47. Some prices
rest on very thin links. The largest estimates rely on Guchiye in
markets with no local metric report in any of the three waves.

Five repeats of five household folds reuse 166 metric reports. The table
compares the 766 predictions supported by all methods. The hierarchy made
816 of 830 predictions. The inner validation target here is the individual
metric purchase. Error is log predicted price less log observed price.
MedAE takes absolute differences from zero and raw MAD from the median.

| Method or tuning loss | Mean absolute | MedAE | Signed median | MAD | 90th percentile absolute |
| --- | ---: | ---: | ---: | ---: | ---: |
| Local CD | .277 | .104 | .028 | .102 | .652 |
| Market, stable over time | .265 | .109 | .036 | .119 | .627 |
| Country, stable over time | .263 | .125 | .042 | .116 | .570 |
| Hierarchy, mean absolute | .270 | .121 | .043 | .116 | .652 |
| Hierarchy, MedAE | .258 | .095 | .035 | .104 | .642 |
| Hierarchy, MAD | .267 | .110 | .039 | .108 | .654 |
| Hierarchy, mean squared | .260 | .118 | .037 | .108 | .614 |

MedAE tuning improved the typical error against local CD in three of five
splits. The ranking changes when the test removes every metric buyer in a
village-round. Two of 33 target cells then have no purchase left. Among the
30 cells supported by both country pooling and the hierarchy, MedAE was
.235 for national sizes, .404 for the hierarchy tuned on individual
MedAE and .229 when tuning on MAD with metric buyers masked by cell.
The latter is close to national pooling. These results give little reason
to prescribe one loss for every target.

The package-size diagnostic hides the stated 100 kg size on five purchases,
leaving their counts and bills intact. A single country equivalent of
82.74 kg has zero MAD about its own median despite a substantial error.
The individual MedAE selector gave a median equivalent of 95.58 kg and
the time-stable village model 96.10 kg on the five. These are checks
against reported codes. Actual mass still needs independent measurement.
