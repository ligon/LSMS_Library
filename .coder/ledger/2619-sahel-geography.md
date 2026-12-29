# Prior-Art Ledger — #2619 sampling geography and #2616 Niger

**Search tier used** — git and ripgrep at `60ea6d443`. GitNexus was unavailable.
This ledger follows `README.md`, `TEMPLATE.md` and `STANDING.md` in this directory.

## §1 Task

Describe the fields served by `cluster_features` at each public wave of
Benin, Burkina_Faso, Guinea-Bissau, Niger and Senegal. Check the household
`sample` separately. After #2650, Niger's `District` definition changes
once, between 2014–15 and 2018–19. Preserve the observations and sampling
decisions.

## §2 Existing machinery

| Existing path at the base | Evidence and reuse |
|---|---|
| `lsms_library/sampling.py:553,695,1292,1407,1443` | `SamplingRecord`, validation, load, attach and merge. `tests/test_sampling.py` covers the existing blocks. Geography uses the #2648 contract, pending on this base. |
| `lsms_library/country.py:4724,6649`, `lsms_library/feature.py:218,405` | Country property, frame metadata, merge and wave slicing. No new carrier. |
| `country.py:3813,16071,16140` | Projection selects the most complete observed row, breaking ties in input order. See `tests/test_gh323_grain_contract.py`. |
| `country.py:4920,5281,5795` | Cluster lookup, household market precedence and existing preferred labels. See `tests/test_niger_region_labels.py` and `tests/test_burkina_faso_district_labels.py`. |
| `Burkina_Faso/2014/_/mapping.py:490-550`, `2021-22/_/data_info.yml:328-358` | Strict mode in disputed ZD, then core for ties. Later both covers supply geography. See `tests/test_gh1060_1057_burkina_cluster_features.py` and `tests/test_burkina_faso_cs_cluster_features.py`. |
| `Niger/{2011-12,2014-15,2018-19,2021-22}/_/data_info.yml`, sections starting at 94, 135, 263, 289 | First passage stratum, household cover department, then EHCVM department and city labels. Compare `tests/test_gh812_ehcvm_strata.py` for the separate `sample.strata` path. |

## §3 Definitions and conventions

Inherit `STANDING.md` §3, `CLAUDE.md` sections on grain, Site C and cluster
identity, and `lsms_library/data_info.yml:115,909,958-984`. Use each
`_/data_scheme.yml` and wave's own `cluster_features` and `sample` bindings.
Country evidence in the base `_/CONTENTS.org` files includes

- Benin 410–432, 1097–1134, 1279–1320 and Guinea-Bissau 142–166,
  541–606, 862–880, 1115–1137. Compare ledgers `323-benin.md`,
  `323-guinea-bissau.md` and `1575-four-country-strata-integration.md`.
- Burkina_Faso 576–604, 741–808, 2975–3024, 3064–3132 and 3651–3659.
  See `1059-burkina-district.md` and `1573-burkina-2014-strata-labels.md`.
- Niger 59–75, 100–112, 153–157, 210–218, 436–438, 2491–2540,
  3219–3227 and 3661–3692. Compare `323-niger-config.md` and the
  `panel` and `served_strata` evidence in `_/sampling.yml`.
- Senegal 17–40, 246–254, 365–411, 480–497 and 1053–1071.
  The French BID defines DR as an enumeration area.

## §4 Invariants

Inherit `STANDING.md` §4. Coverage precedes Feature padding. Strata,
point lineage and household residence each have separate evidence.
The previous wave is field-specific. A repeated serial or spelling alone
cannot locate a boundary. Keep both Burkina Faso covers. Preserve separate
Niger city categories, including where a bare department name also occurs.

## §5 Reuse decision

Extend only the wave records under `Sampling` with #2648 field metadata.
Reuse the existing spellings, selectors, sample, and market logic. The new
test exercises the country records without survey fixtures. Include
measured counts where they explain the choice of source or coverage.
Compare the selected labels with survey inputs separately.

## §6 Open questions

Niger's integrated baseline includes #2650 and the household lookup for
#2626. Both ECVM/A cluster tables use questions 10 and 11. Compare the
2014 household cover at the full key with its cluster projection and
preserve the four department and two region differences. The earlier
stratum binding in §2 describes the original review base only.

The five-country comparison on the integrated tree covered 13 waves,
7,668 clusters and 397 groups, counting 3,434 rows without a District.
It verified the separate household labels, both first-passage cluster
definitions and the city prefix in EHCVM. Five hundred and fifty
Burkina Faso cluster keys recurred with 547 matching province labels.

### Phase 3 — verification

- `geography.cluster_features` — OK (§§2–5) for configuration and
  documentary evidence. The public-wave census, field bindings, release
  sidecars, separate sample columns and unchanged sibling records passed
  the independent YAML check. Niger's department labels retain an unknown
  parent requirement pending verification of uniqueness.
- `CONTENTS.org` additions — OK (§§3–4). The comparisons distinguish
  spelling from classification, and source disagreement from projection.
- `tests/test_gh2619_sahel_geography.py` — OK (§§2–5) for collection and
  source review. The accessor needs #2648. Local checks covered the
  existing mapping, strata and projection logic. Final public reads and
  release comparisons require the assembled tree and private reader.
