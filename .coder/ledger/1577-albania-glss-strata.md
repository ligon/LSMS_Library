# Prior-Art Ledger — six served stratum records (#1577)

Search tier used was ripgrep and Git on 5d46293a5, including the #793
resolution tests, #1577 issue history and #2471 typed empty columns.

## §1 Task, restated

Describe the delivered `sample().strata` field in four Albanian waves
and the first two GhanaLSS waves. Preserve the sampling design statements,
panel metadata, observed values and weights.

## §2 Existing machinery

| Symbol | Source | Use |
|---|---|---|
| `SamplingRecord.strata_holds` | `lsms_library/sampling.py:611` | Current vocabulary and provenance checks |
| `records_for_frame`, `attach` | `lsms_library/sampling.py` | Wave selection and the placeholder for an unrecorded wave |
| `sample.py` | `Albania/{2002,2003,2004,2005}/_` | Test each native producer with contrasting fields and labels |
| `sample` | `GhanaLSS/{1987-88,1988-89}/_/mapping.py` | Verify the Y00A records and two recovered interviews per wave |
| `test_the_tag_agrees_with_the_served_strata` | `tests/test_sampling.py:2808` | Run delivered-value checks on every newly tagged wave |

## §3 Definitions & conventions in force

See STANDING.md §3 and `lsms_library/sampling.py:305–355`. The first two
GLSS rounds have an Appendix I settlement classification. See GhanaLSS
CONTENTS under Panel Linkage and the Appendix I discussion. The 2003
Albania producer uses the first BHID row in the individual interview file.
The 2004 producer supplies no stratum, as documented in `absent_columns.yml`.

## §4 Invariants & assumptions

STANDING.md §4 applies. A delivered column does not document a design.
A first-wave record does not imply a preceding panel boundary. Keep
testing the #793 fallback against an explicitly unrecorded first wave.
The last two Albania waves and the later GhanaLSS regions have separate
provenance questions.

## §5 Reuse decision

Use existing `native-label`, `native-code` and `absent` records. Albania's
producers are scripts, outside the YAML declaration guard. Exercise their
actual reads and writes, as in the existing Tanzania UPD test.

## §6 Open questions for the human

Resolved 2026-12-27 for these six records. No gap filling or changes to
sample membership were authorized.

### Phase 3 — verification

At 256233c5e the sampling tests passed in both selections (390 synthetic
and 9 data checks). On an isolated cold build the Albanian producer
comparison reproduced cluster, settlement, stratum and both weights in
all six waves, including all 46 missing codes in 2003. The two early
GhanaLSS waves contributed exactly the 6,345 missing stratum values in
the 56,334-row table. Verified the source dictionaries, Appendix I and
the Country and Feature frames, including wave-restricted metadata.
Only the six records, their documentation and their tests change.
