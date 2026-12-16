# Prior art for EHCVM shock dates and follow-ups (GH #1957)

Git history and ripgrep at `da7448a7f` (GitNexus unavailable). Inherits
[STANDING.md](STANDING.md) and [1957-shock-events.md](1957-shock-events.md).

## §1 Task

Apply the [13 December ruling](https://github.com/ligon/LSMS_Library/issues/1957#issuecomment-7679993363)
to the shocks hooks in Niger, Burkina Faso and Mali. Resolve items 1, 1b, 6,
8 and 9 for these countries while preserving their eleven waves' held rows.

## §2 Existing machinery

| At the pin under lsms_library | Role and tests |
|---|---|
| `countries/Niger/_/niger_shocks.py:65–251`, `Burkina_Faso/_/burkina_faso_shocks.py:66–252`, `Mali/_/mali_shocks.py:70–258` | Local screen, rank and month vocabularies, common body, grid evidence and key guards. `test_gh1917_ehcvm_shocks_occurrence.py` checks the body, raw releases and YAML hooks. |
| Each country's `_/mapping.py:18` and both EHCVM waves' `_/mapping.py` | Pre-EHCVM and post-coping calls to the shared rule body via `_formatting_leaf.py:9–29`. See both `test_gh1556_ehcvm_shocks_*` files and `test_gh1562_coping_build.py`. |
| `country.py:2900–2968,3386–3401` | Supplies t before the hook, stacks the two Burkina Faso files and stamps per-wave date reports. See the #1917 wave tests. |
| `shock_events.py:17–41,51–157`, `datetime_parse.py:566–624,641–653` | Importable error, positional blank checks, independent component parsing, counts and warning replay. See `test_gh1957_shock_events.py`. |

## §3 Definitions

Use STANDING §3, `data_info.yml:109,938–977,1102–1149`, the dated #1957 ruling
above and each country's `_/CONTENTS.org` entries for #1562 and #1917.
A recorded answer to any follow-up counts, including raw fillers, a negative
answer in a grid and a coping write-in. A blank does not. Timing is optional,
occurrence is required at country grain, and the two timing fields retain
their own precision. Niger's discarded day entails no imputation.

## §4 Invariants

Follow STANDING §4 and CLAUDE.md's data access and cache rules. Preserve the
2018–19 layout guards, coping positions and sets, Niger option 25 derivation,
and the panel and `CS_` namespaces in Burkina Faso (#1276 R34). Refuse an
unanswered occurrence with only unserved evidence. Preserve the all-null
drop and never admit a new keyless or colliding report. Restrict recall
counts to sourced windows. Distinguish the 14B.02 occurrence window from
14B.03's gate on effects and coping. Keep early dates.

## §5 Reuse decision

Reuse `recorded`, `any_recorded`, `ShockMembershipError` and `shock_component`
from §2. Extend only the three existing adapters, their tests and country notes.
Keep the local French labels, the 9999 sentinel and a strict YYYY-MM-DD split.
A datetime conversion would impute or bind components that must stay separate.
Use ordinary wave and country audit transport.

## §6 Decisions

No open policy questions. Both 2021–22 household forms in each country
give three years at 14B.02 (Niger PDF p. 67, Burkina Faso and Mali p. 69).
The earliest possible year for a 2021 interview is 2018. The 2018–19
workbooks confirm three years at S14_Chocs C5. Mali's 2017–18 form does
the same at 5.02 (PDF p. 10). Only 2021–22 collects dates.

### Phase 3 — verification

- `_label`, `mark_coping_grid` and `experienced_shocks` — OK (§§2–5).
  Synthetic blank-only No and unanswered rows disappear at finalization.
  Raw fillers and negative grid answers count. No empty member of a served
  coping set occurs in the 98,326 reports from eleven waves.
- `_date_parts` and `_date_component` — OK (§§3–6). Malformed strings and
  unknown labels fail. Impossible numbers leave the other answer intact.
  The held data have none. Niger keeps 38 early dates, Mali 120 and
  Burkina Faso zero. The latter's two files have 74 unknown years and
  2,039 unknown months, including 43 reports missing both.
- `ShockMembershipError` and the shared rule body — OK (§§2, 4–5).
  The three bodies still match. A forked worker returned the original
  error type and message from each leaf. At the pin, direct internal
  worker relay filed both date reports but did not display warnings
  attributed to a private leaf. The public caller handles this separately
  in the shared consumer (`6ccd622f0`).
- `test_gh1917_ehcvm_shocks_occurrence.py` — OK (§§2–5). Source checks,
  synthetic outliers and both cache tiers pass. Against `41b106c9f`, all
  33 full-build and 50 isolated-wave frame comparisons match exactly,
  including Country, Feature and both declared food_coping tables. These
  checks used one build worker. The three producer edits move all 74
  country and 271 wave hashes in these countries at the pin.
