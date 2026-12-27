# Mali EAC-I 2014–15 coping and housing responses (GH #2482)

Search used ripgrep and Git history, including the #1287, #1494,
#1983 and rCSI records. The baseline is STANDING.md.

## §1 Task

Retain explicit Manquant responses in the 2014–15 housing and day-count
tables. Keep the corresponding value missing. A separate nullable flag
records the missing code, following the 26 December 2026 decision.

## §2 Prior art

| Source | Use |
|---|---|
| `Mali/_/missing_codes_tier_a.yml` | Code 9 is kept as a label for s07q11–12 and decoded for s17q02a–e. |
| `missing_codes.collect_masks`, `residence_mark` | Identify coded responses on a numeric read, excluding skip-only positions. |
| `data_info.yml`, `ResidenceMissingCode` | Reuse the column naming convention for an explicitly recorded code. |
| `Mali/2014-15/_/mapping.py`, `food_coping.py` | Keep the two wave build routes and household key. |
| `Country._finalize_result` | The all-empty filter stays. An explicit answer indicator preserves otherwise empty rows. |
| `transformations.rcsi`, `tests/test_rcsi.py` | Use only complete day-count sets, including zero days. |

## §3 Definitions

See the Mali country note and scheme. Seven-day answers are distinct
from the FIES battery. Roof and floor are independent responses.
Each new flag is True for an explicit missing code and False for an
observed answer. It stays unknown wherever neither is available.

## §4 Invariants

Preserve EACI14_ household keys, the cluster join and the five distinct
strategies. Skip blank or out-of-range counts. No all-empty exemption
for other tables or waves. Preserve education's Unknown and the existing
community price eligibility conditions.

## §5 Reuse

The indicators report original answers. They have no inferred values,
and need no computed-value registry key. Use the current wave hooks,
numeric mask collection, nullable dtypes, and optional country columns.
No other country needs these columns.

## §6 Open questions

None for these three responses. The seed and fertilizer reconciliation
is a separate change.

### Phase 3 verification

The four regression checks in `test_mali_2014_missing_responses.py`
failed on development. The corrected read agrees with all five
question columns, including 759 explicit missing answers. It reproduces
all 3,645 complete scores. Both housing indicators agree with the
release, including 17 households with both materials missing. Other
waves carry no 2014–15 codes.
