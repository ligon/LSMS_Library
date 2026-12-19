# Tanzania Section J source and total quantities (GH #1993)

2026-12-16 UTC. Base `ade1c0a45fb359f7b10f20d726ffbd9a7e1aac6e`.
Search used git and ripgrep without a GitNexus index.

## §1 Task

Measure a discrepancy between total food consumed and source quantities
in the six Tanzania NPS waves. Separate different forms, single-source and
multiple-source answers, and mass from volume. Explain the optional
valuation exposure independently of the existing high-quantity checks.
Preserve every released answer.

## §2 Existing machinery

Paths except tests are relative to `lsms_library/` and
`countries/Tanzania/` as appropriate.

| Anchor | Role and precedent |
| --- | --- |
| `2008-15/_/food_acquired.py:8`, `2019-20/_/food_acquired.py:8` | UPD J1 and SDD J1 input declarations and metric scales |
| `2020-21/_/food_acquired.py:19,52` | J1 and J1A are disjoint. Only J1 passes Q2 through the unit helper |
| `_/tanzania.py:372,543,670,749` | Label mapping, deduplication, source reshape and conversion. The claim that totals are redundant requires qualification. The file digest is pinned in `tests/test_gh905_tanzania_signed_sums.py` |
| `_/_j1a_units.py:30,54` | #1972 registered decode, unknown sentinel and metric conversions. `tests/test_gh1972_tanzania_j1a.py` ensures Q2 never supplies a source answer |
| `local_tools.py:2401,4868` | Sanctioned input and household ID walk |
| `quantity_audit.py:1036,1153` | Site Q high-tail reports on served quantities. They have no Q2 field |
| `transformations.py:3527,3893` | Existing median-price valuation and expenditure contract |
| `tests/test_gh1972_tanzania_j1a.py:170,244` | Synthetic and real-data tests for both forms |

## §3 Definitions

Use `STANDING.md` §3 and `CLAUDE.md` “Derived Tables”. Tanzania
`_/CONTENTS.org:4054–4071,4115–4153,4287–4350` gives per-source and
question semantics. Q2 is a total. Q3 denotes purchases and Q4 spend.
UPD J1 uses Q6/Q7 for own and gifts, later J1 and J1A use Q5/Q6. J1A's
Q2b is a metric restatement when Q2 is nonmetric. Neither Q2 nor Q2b
supplies the unit or amount for any individual source.

## §4 Invariants

Inherit `STANDING.md` §4. Follow the multi-round and Tanzania panel skills
and the live #114 WAITING in `_/CONTENTS.org:1288–1391`. Count one agreeing
row per interviewed household/item/round in UPD. Do not count repeated
UPHI copies, combine the Extended and Refresh cohorts, or treat 2020-21
as one form. Never infer a density, sentinel, source code fix or genuine
consumption change from a numerical disagreement.

## §5 Reuse decision

Use get_dataframe before canonical reshape, test/audit style from #1972,
the country label mapping, existing identifier machinery and published
valuation and high-tail outputs. The new comparison needs the raw unit
codes and two total fields that the canonical table omits. Keep it opt-in
and aggregate. No production code, digest, mapping or prior tests change.

## §6 Open questions

The producer would need to identify which answer, if either, should be
corrected. This task measures reported inconsistencies and the effect of
using the observed source quantities. It cannot establish a correction.
