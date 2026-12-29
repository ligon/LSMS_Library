# Prior-art ledger — Togo asset resale amounts (#1566)

Inherits [STANDING.md](STANDING.md). Search with Git and ripgrep at
`60ea6d443`. The shared ledger skill was unavailable. This follows the
repository's README and template.

## §1 Task

Distinguish features of the released 2021–22 `s12q09` from effects of the
reader and the default `assets()` view. Use the preceding Togo wave and both
EHCVM rounds of Benin and Côte d'Ivoire as controls. Preserve the decisions
on missing codes, item names and grain.

## §2 Existing machinery

| Anchor at the pin | Use |
|---|---|
| `slurm_logs/isa_backlog_2026-11-12/scripts/ehcvm2-2021/s12_check.py:18-34` | Earlier positive-value, exact remainder and item counts. Its default reader now decodes missing codes. It contains no quantity-product check. |
| `lsms_library/local_tools.py:2345,2419,2879` and `CLAUDE.md` §Data Access, §Missing-value codes | Use the sanctioned reader with and without decoding. Only read held sources in an isolated data root. |
| Wave `_/data_info.yml`, Togo 2018:199 and 2021–22:179, Benin 2018–19:292 and 2021–22:199, CotedIvoire 2018–19:242 and 2021–22:229 | All six map item, count, age, acquisition and resale directly from Section 12. The three `tests/test_*_2021_wave.py` owned-line tests check lengths and sums. |
| `Togo/_/missing_codes.yml:10`, `Benin/_/missing_codes.yml:11,23`, `tests/test_gh2161_census_code_values.py:53`, `tests/test_gh2062_ehcvm_section12_amounts.py:40-76` | Apply the existing field-specific decisions. Compare the complete surviving line, including its other amount. |
| `lsms_library/country.py:1558,6359,6476-6491,6533,6816`, `tests/test_gh1710_asset_label_collision.py::test_unapproved_countries_keep_silent_relabel` | Observe the default rename after grain normalization. Keep duplicate keys and multiplicities. See [the #1710 ledger](1710-asset-label-collisions.md). |
| [Consumption ledger](sweep-agw-consumption-20261221.md) §5, `Togo/_/CONTENTS.org:502,1108`, `CotedIvoire/_/CONTENTS.org:840` | Annual expenditure and welfare totals are separate from resale estimates. Require matching concept and grain for a direct comparison. |

## §3 Definitions and conventions in force

- [STANDING.md](STANDING.md) §§3–4, `lsms_library/data_info.yml:149` and
  the three country schemes define the registered item table. Keep
  `s12q01` distinct from the preferred label. A camera and a camcorder
  can both become Camera.
- Togo's `_/CONTENTS.org:863,991,1445,1736,1855,1937` distinguishes
  the 2018 `Data1` holding, the reversed catalogue titles, the 25- and
  five-franc grids and the #2161 ruling. The 2021–22 release contains
  owned rows only. Do not infer a negative response from a missing row.
- Benin's `_/CONTENTS.org:314,1418,1718,1782` distinguishes visits,
  panel IDs and the #2062 decision. Côte d'Ivoire's `_/CONTENTS.org:23,50,1385`
  distinguishes the earlier file layout and the later non-interviewed covers.

## §4 Invariants and assumptions

- Compare countries and rounds separately. Check cover and sample coverage,
  one visit per cluster, native key uniqueness and all-null lines before a
  many-to-one join. The default served key need not be unique.
- For positive integer counts, an exact off-grid amount can reach the grid
  by multiplication only at counts above one. Test proximity and rounding
  separately against the same rule at count one.
- A shared float multiplier or an annual spending match cannot establish
  a producer's editing rule. Keep the controls and the counterexamples.

## §5 Reuse decision

Reuse the default Country API, the existing lookup and the shipped missing
decisions. The earlier check lacks paired native/decoded observations,
a multiplicity-preserving served comparison and tests of ratio predictions
across visits. Keep these as private aggregate diagnostics. No new estimator,
price convention, classification, public API or cache input is needed.

## §6 Open questions for the maintainer

Attribution needs the producer's editing rule, an independently observed
pre-edit value or a reproducible discriminating identity with its exceptions.
Any change to the release values requires a separate decision. No treatment
is proposed here.

### Phase 3 — verification

- `test_keep_resale_precision_and_pairing` — OK (anchored on §§2–4).
  All six synthetic country-wave cases preserve the exact resale, purchase,
  count and age vectors across cold and warm reads. Only the fields covered
  by the two missing-code decisions change. The repeated preferred labels
  leave four separate rows.
- Country notes — OK (anchored on §§2–4). The Benin correction reconciles
  its conflicting accounts of relabelling with the order in
  `_finalize_result`. The Togo and Côte d'Ivoire notes delimit the product
  check and the applicable missing-code rules. No build input changed.
- Private comparison — OK for the synthetic checks (anchored on §§4–6).
  The count-one identity, exact Stata round trip, deliberately broken
  pairings, donor perturbation and conditional permutations all behaved as
  expected. These checks establish no release prevalence or editing rule.
  The held-file run and confirmation of the form wording remain with the
  authorized reader.
