# Tanzania village price review (#2633, #2649)

Search used Git and ripgrep at `37a201d2b`. GitNexus and the shared
prior-art-ledger skill were unavailable. Used the repository template,
STANDING.md, the Tanzania and Feature guidance and the Feature audit guide.

## §1 Task

Check the 2020-21 village rates against the coverage of the #2657 review.
Separate possible transpositions by source item from comparisons with the
district capital and local purchases. Preserve the served table, diagnostic
and all existing decisions. Private source comparisons belong in the
coordinator's aggregate verification.

## §2 Existing machinery

Paths below are under `lsms_library`. See also ledgers 1091 (Tanzania
community builder), 1045 (community clock), 2632 (price review) and 2484
(published weights).

| Location | Evidence and reuse |
|---|---|
| `countries/Tanzania/2020-21/_/community_prices.py:19-44`, `_/tanzania.py:2328-2450` | Native village division, aligned description and source variety. #840 and #1091 tests cover assembly. Keep #905's pinned module intact. |
| `countries/Tanzania/_/categorical_mapping.org:646,1050` | Separate household and market code spaces. Market codes 7, 21 and 22 map outside the fourteen labels. |
| `countries/Tanzania/_/tanzania.py:2509-2658`, `2020-21/_/data_info.yml:4,94` | Use the existing interview crosswalk (#113, #1045) and sampling cluster. A resolved link need not be one-to-one in reverse. |
| `diagnostics.py:652`, `_community_prices.py:26-31,80-191`, `crop_valuation.py:1855` | #2657 uses the village triple only, collapses within variety first and excludes the entire linked cluster. See `test_gh2632_community_prices.py`. |
| `countries/Tanzania/2020-21/_/food_acquired.py:20-92`, `_/_j1a_units.py:34-78`, `country.py:5096` | Purchased Q3 and Q4 on both forms. The served Kg label can also include volumes. Check source units separately. The household join reads all sample waves. |
| `local_tools.py:938,960,2419,3425`, `feature.py:1577,1965` | Held-source checks, numeric and labelled reads, existing mappings, canonical alignment. |
| `source_access.py:225-245,321-329,369-403` | Use the wave inventory and checksum-verified native projection. Compare all eligible rows, including ordinary purchases of multiple units. |

The filed evidence in `slurm_logs/price_sources/Tanzania/REPORT.org:130-140`
describes the market form. The #1091 review in
`slurm_logs/isa_backlog_2026-10-21/1091-Tanzania-diagnosis/DIAGNOSIS.org:95-97`
distinguishes positive pairs from pairs with a resolved unit. See the
corresponding `1091-Tanzania-independent/REVIEW.org:43-53` on the two
location triples. These are prior findings, pending fresh private replay.

## §3 Definitions

Inherit STANDING.md §3, CLAUDE.md on cluster identity, and
`lsms_library/data_info.yml:310,499,4440`. See Tanzania's
`_/data_scheme.yml:819-895` and `_/CONTENTS.org` under #113, #840, #2652,
#1091 and #1972. The community key is an interview. Household unit
values measure purchases. The two district and village amounts have their
own unit codes. Neither comparison identifies the true village price.

## §4 Invariants

Inherit STANDING.md §4. Keep #114's earlier split-off caveat separate.
Compare each kg report by source code across other interviews. For the
linked comparison require a cluster match, Region and Rural, and give
each other cluster one vote. Never pool visits across waves. Exclude
multi-report cells from attributing a discrepancy to a single quote.
Keep source keys and answers private. No adjustment, new warning, donor
policy, label edit, or change to geographic or household definitions.

## §5 Reuse decision

Exercise the existing driver, Country, Feature and the opt-in linked
screen. Use independent arithmetic only for verification. The Ethiopia
source rule explicitly excludes unit payments and does not cover Tanzania.
Neither the published-weight ladder nor the linked screen implements
#2649's two-reference comparison. Test the current boundary and ordinary
controls. Leave alternative rates and deletion checks in private evidence.

## §6 Open decisions

Whether to extend the scope of review, or to treat any source answer
differently, requires a maintainer decision. The directed rice transfer
experiment needs the original fitting specification for exact replication.

## Phase 3 — verification

- OK (§§1–3) — `test_village_driver_divides_once_even_when_the_district_differs`
  exercises the actual Y5 driver with fabricated forms. Both native unit
  bases, the unresolved-unit gate and ordinary lots are covered.
- OK (§§2–5) — the two data-free diagnostic tests in
  `tests/test_tanzania_village_price_basis.py` check eligibility, shared
  cluster contributors, leave-cluster-out voting and refusal of an
  unsupported source screen. The Tanzania #905 digest and existing tests
  are unchanged.
- OK (§§3–5) — the note after #2652 distinguishes interviews from sampling
  clusters, village from district amounts, and original Q3 codes from
  served units. Neither report justifies a change in valuation.
- Pending private evidence (§§1–6) — the held-source test at line 140
  checks Country and Feature against each eligible record. Its assertions
  were exercised on invented data. Only the coordinator can run the
  held-source comparison, including the overlaps, local controls, form
  checks and village deletions. No live count is inferred from an issue.
