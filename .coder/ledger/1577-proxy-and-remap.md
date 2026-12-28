# Prior-art ledger for region, district and remapped strata (#1577)

## §1 Task

Tell readers when a region or district is served in `sample().strata` in
eight reviewed waves and expose the original producer labels behind three
IHS2 label changes. Preserve sample composition, strata and weights.

## §2 Existing machinery

Searched the Git history and repository at 5d46293a5, the #1577 report
and the source checks for the individual survey rounds.

| Existing tool | Reuse |
|---|---|
| `sampling.py`, `STRATA_HOLDS` and `_check_served_strata` | Validate the new categories and name their first records per #1134 |
| `Wave.column_mapping` and `Malawi/_/categorical_mapping.org` | Keep the existing district lookup and compare its output to the input label |
| `Malawi/2016-17/_/mapping.py`, `sample` | Use the wave hook to stamp derived rows after reading a private source column |
| `Country.derivation_inputs` and the #1577 IHPS example | Replay source values keyed by wave and household |
| `tests/test_sampling.py` | Check the record, registry and observed labels in both directions |

## §3 Definitions

See STANDING.md §3, the sample skill, `sampling.py` and #1577. The
producer's sampling design is a separate statement. CILSS records a
geographic region in the weight files. GLSS5 folds its case and GLSS6–7
keep the file labels. IHS3 serves district. IHS2 serves the producer's
own strata with a district spelling lookup.

## §4 Invariants

STANDING.md §4 applies. Keep the IHS2 draw clusters from `psu` (#323),
all category memberships and the recorded field names. Keep the separate
IHPS carry and the unresolved mixed-wave cases. No inference about the
draw follows from the eight geographic fields.

## §5 Decision

Extend the metadata validator and guide together. Retain the existing
stratum producer. Register a derivation on each changed IHS2 value and
provide the numeric code and issued label for those rows. Keep the
existing every-row checks for constructions and require a matching key
on precisely the remapped subset.

## §6 Maintainer rulings

On 2026-12-27 the maintainer authorized `geographic-proxy` on eight
waves, and `remapped-label` with a derivation on the 1,680 changed IHS2
records only. The remaining 9,600 retain the original wording.

## Verification

Compared all 160,633 sample records from the three countries by key
on both Country and Feature. All pre-existing values including weights
agree, apart from the newly recorded derivation. For Malawi the full
sample now puts `Derivation` just before `SampleComponent`. In a pooled
sample the order can depend on which country is first. Use column names.

Only the 30 Malawi country and 30 IHS2 wave cache keys move. The shared
build fingerprint does not change. The additional records document
the content of `strata`. In Côte d’Ivoire the resulting record has
no design tag, whereas the former placeholder read `unrecorded`.
The independent review included a separate source replay. The joint
regression selection passed 608 tests with the other pending changes.

The integrated review found that adding a separate `mapping.py` in
IHS2 advertised a new table called `mapping`. The sample hook and
derivation now share the existing `2004-05.py` wave module. The
discovery test checks the sample, interview date and consumption
formatters together and excludes both module stems as table names.
