# Prior-art ledger for #1983, Mali food quantities, 2026-12-16

Search used git and ripgrep, with GitNexus unavailable. The baseline is
`ade1c0a45`, [STANDING.md](STANDING.md) and
[the #1594 ledger](1594-mali-s13-raw-sentinel.md).

## §1 Task

Apply the confirmed missing quantity codes to Mali EACI 2014-15 section
13 purchases, own production and gifts in both passages. Keep valid
quantities, reporting units and cash recoverable. A payment with an
unobserved quantity must not supply a price for another visit. This is
the Mali treatment within the broader source inventory in #1983.

## §2 Existing machinery

- `Mali/2014-15/_/data_info.yml:100–135` reads `EACIALI_p1/p2.dta` into
  three distinct streams. Its `mapping.py:80–146` applies #1594 after
  selecting contributions. See `tests/test_mali_1594_raw_food_sentinel.py`.
- The exact-decimal precedent is `Niger/_/niger.py:2128–2134` and
  `tests/test_community_prices_variety.py::TestNigerQuantitySentinels`.
  Mali's crop `_is_quantity_sentinel` at `Mali/_/mali.py:516–534` also
  masks 99 and uses a tolerance. Neither policy belongs to section 13.
- `Wave.food_acquired` exposes the mapped inputs. The ordinary country
  reducer in `country.py:14611–14725` uses the additive columns declared in
  `feature.py:754`, with `sum(min_count=1)`. #1594 tests the reducer.
- `transformations.py:972–1027` documents the currency unit `Value`,
  including Serbia's missing quantity. Its `food_acquired_valued`,
  `food_prices_from_acquired` and `food_kg_factors` consume the collapsed
  amount and quantity. See `tests/test_962_unit_sentinel.py` and
  `tests/test_food_expenditure_coverage.py`. `_food_iu.py:144–176` also
  checks usable quantities in the independent-unit path.

## §3 Definitions

Use [STANDING.md §§3–4](STANDING.md), the food schema in
`lsms_library/data_info.yml` and `Mali/_/CONTENTS.org:777–790,1368–1384,
3617–3647,3798–3814`. Only purchases have a recorded amount.
`Unknown` denotes an absent unit. `Value` denotes a local-currency
observation. The missing quantity stays missing. The approved exposure
is two seven-day asks and the public series has no passage index (#851).

## §4 Invariants

Only `s13q03a/04a/05a` have the #1983 ruling. Match 9999 and the exact
double and promoted single representations of 9999.9 before any grouping.
Preserve neighboring values, other fields, original stream selection,
the exact 99,999,999 monetary mask and observed zeros. Never infer quantity
from currency. A valid amount linked to a coded quantity contributes to the
expenditure sum but never to a physical-unit numerator.

## §5 Reuse decision

Extend only the 2014-15 stream mapper. Reuse the existing eligibility and
#1594 logic, canonical additive reduction, expenditure sum, price filters,
metrology and valuation. Isolate a coded quantity's usable payment on
`u=Value` before the reducer can add it to a paired amount. The raw unit
remains available in the source field. No global allowlist or new estimator.

## §6 Boundaries

Other fields, rounds and the library-wide inventory remain independent.
The replay on the pinned release provides an external aggregate oracle.
Verify mixed and all-missing cells, physical-unit and price paths, labelled
and numeric sources, both cache states and the footprint of the wave edit.
