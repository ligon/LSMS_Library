# Tanzania district labels following #2591

Search used ripgrep and Git at `7aacb5eec`. The country notes through
issue #2591 include the UPD panel caveat (#114) and the correction
about district differences (#837).

## §1 Task

Use the approved district spellings in both sampled and current places.
Preserve the survey forms and their codes, withheld addresses, cluster
identity and both existing and newly introduced market definitions.

## §2 Existing machinery

| Source | Behavior and tests |
|---|---|
| Tanzania `_/categorical_mapping.org`, District | The existing dictionary maps reported names to display names. `Country._apply_categorical_mappings` labels the sampled district and `_market_lookup` uses the same table. See `test_gh1440_market_mapper_parity.py`. |
| Tanzania `_/tanzania_residence.py:228–268` | Selects a verified preloaded or re-entered address. `_place_label` reads the same Org file during the build. See `test_gh2290_tanzania_household_residence.py`. |
| Tanzania `2008-15/_/categorical_mapping.org`, upd_district_code | #1441's round-three responses and year-five labels. `test_gh1441_tanzania_district_code.py` checks the original evidence and early displays separately. |
| `lsms_library/country.py:14492` | `_tanzania_residence_market` uses the sampled cluster in the first round, then the reported home. See `test_gh2591_tanzania_residence_markets.py`. |
| `country.py:5152`, `transformations.py:4908` | The valuation ladders use sampling geography. See `test_purchase_gap_valuation.py` for the bare and region-qualified steps. |

## §3 Definitions

See [STANDING.md](STANDING.md) §3 and
[the market ledger](2591-tanzania-residence-markets.md) §§3–4.
`lsms_library/data_info.yml:740–746` says “One name can occur in two
regions, so use the pair.” Tanzania `_/CONTENTS.org` records the
council and boundary questions (#837), changing codes (#1441),
Mbozi (#2147) and withheld addresses (#2290).

## §4 Invariants

See STANDING.md §4 and AGENTS.md on categorical mappings. The country
table must remain in its file for the direct reader. A raw lookup key
can carry a double encoding under #805. Preferred labels must be clean.
A new spelling cannot assign a place when either source withheld it.
Keep the round-three codebook and the year-five cross-check verbatim.

## §5 Reuse decision

Extend only the existing District table. Add three case variants and
three observed 2019–20 labels, and use Chake Chake for both joined
inputs. No new decoder or change in geographic resolution is needed.

## §6 Decisions

The maintainer selected the spaced form and Kaskazini A and B using
the original value labels. Keep Mbalali distinct from Mbarali, and
leave the unobserved preloaded B label and disputed aliases alone.

### Phase 3 verification

- **OK (§§2–5)**. The country District table is the sole production
  change. Both Org reading paths agree. The #1441 raw table still says
  CHAKECHAKE at 551 and all 32 round-four households with the spaced name
  use that code. Three observed Kaskazini inputs each identify a single
  code in the relevant 2019–20 column and agree with the year-five
  labels. See `test_tanzania_district_labels.py`.
- **OK (§§3–4)**. The #2290 comparison changes only in 2019–20, from
  305 to 302 differing district labels. The #2591 paired market has
  343 distinct displays and 973 combinations with wave. The 1,073
  interviews with a district shared across two regions still need both
  names. All 119 missing pairs remain. The guide's three comparisons of
  food and demographic inputs still give the same numbers.
- **OK (§§2,4)**. In fresh builds of `7aacb5eec` and `1a3ab60e74`,
  projecting the old labels through only the agreed spellings reproduced
  the new labels and their missingness. A second reader on the warm
  caches gave the same answers. Both sampled district groupings retain
  their memberships. The only residence merge within a wave combines
  twelve 2019–20 interviews in Kaskazini A.
- **OK (§§2,4)**. Comparing the ordered food and demographic payloads
  and the two direct valuation outputs found no value changes. The
  latter check covered 319,477 acquisition rows per method, including
  132 purchase-gap fills, 30 at the district step. Public median,
  purchase-gap and mixed expenditure outputs and their valuation
  summaries also matched. A targeted run including the source-backed
  Tanzania and market tests passed 223 tests with no skips.
