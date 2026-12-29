# Prior-Art Ledger — missing cluster coordinates in Malawi and Uganda (#2631)

**Search tier used** — ripgrep and git. GitNexus was unavailable. Source references use `11b02eb7ae`.

## §1 Task, restated

Record evidence for the absence of both required coordinates in three
`cluster_features` waves. Keep the fields, their missing values, all rows
and the checks for unexplained gaps, partial coverage and new values.
The same evidence must apply to `Country` and `Feature` reads.

## §2 Existing machinery

| Symbol | File and line in `lsms_library` | Role | Existing check |
|---|---|---|---|
| `site_b_absent_columns` | `absent_columns.py` at 127 | Accept only entries with status and evidence | `tests/test_gh2281_wave_absent_columns_site_b.py` |
| `Country._serve_absent_required` | `country.py` at 6827 | Add missing required columns, preserve their type, validate listed cells and check for arrivals | `tests/test_required_column_absent.py` |
| `report_arrivals` | `absent_columns.py` at 158 | Warn if an expected absence now has values | `tests/test_gh2281_wave_absent_columns_site_b.py` |
| `audit_declared_columns`, `check_declared_columns` | `null_read_audit.py` at 279 and 517 | Measure whole and wave-level gaps, warn and enforce strict reads | `tests/test_null_read_guard.py` |

## §3 Definitions and conventions in force

See [STANDING §3](STANDING.md), `CLAUDE.md` and `lsms_library/data_info.yml`
at 115 and 958–1003 for the cluster index and coordinate fields. Both
coordinates are required by `Malawi/_/data_scheme.yml` at 77–83 and
`Uganda/_/data_scheme.yml` at 75–92 under `lsms_library/countries/`.
Use the two statuses in `lsms_library/absent_columns.py` at 39 and
70–100. An absent point in `sampling.yml` does not distinguish them.

- Malawi 2004–05. The IHS2 household and community forms, English DDI and
  World Bank release 2307 support `not-asked`. See
  `Malawi/_/CONTENTS.org` at 5743–5753 and the #592 census.
  The qualified PSU and the cover fields are in
  `Malawi/2004-05/_/data_info.yml` at 67–89.
- Malawi 2024–25. The common household questionnaire, PDF p. 2, and the
  cross-sectional cover in release 8507 support `asked-not-distributed`.
  Only the 806 IHS6 areas contribute to the table under #1275 R23(a).
  See `Malawi/2024-25/_/data_info.yml` at 221–241 and
  `Malawi/2024-25/Documentation/SOURCE.org` at 5–19.
- Uganda 2019–20. The household questionnaire, PDF p. 2 item 9, and
  release 3902 support `asked-not-distributed`. See
  `Uganda/_/CONTENTS.org` at 2185–2190 and 3194–3215. The earlier
  count of 824 excludes the unlocated row added under #1120. See
  `Uganda/2019-20/_/data_info.yml` at 131–155 for the parish key.

## §4 Invariants and assumptions

[STANDING §4](STANDING.md) applies. Retain the 2004–05 qualified PSU,
the 2024–25 IHS6-only scope, Uganda's parish keys and the unlocated row.
An empty field in an unresolved wave must still trigger the audit.
Albania's two Rural gaps have a reason without a status. The four early
Côte d’Ivoire releases lack both coordinates but the questionnaires
remain unverified. A partially populated wave is a separate case.

## §5 Reuse decision

- **Reuse** the #2281 registry, required-field reader, arrival warning
  and strict checks in §2. This changes no builder or schema.
- **Extend** the two country configurations with six supported cells.
  Keep the historical #1275 comparison and update the current notes.
- **New tests** in `tests/test_gh2631_cluster_coordinate_coverage.py`
  exercise these records and the warnings in two other countries.
  Existing tests use synthetic registries and the Niger records.
- **Correct the guide** at `docs/guide/country.md` lines 70–74.
  Its strict-read example relied on Uganda's 2019–20 gap. Test that
  case and a remaining strict error in Côte d’Ivoire directly.

### Verification against §§2–5

The four-country read preserved 13,398 rows. A comparison of 36 results
from cold and warm reads preserved the frames, types, metadata and other
warning messages. The two country and fourteen wave cache fingerprints
matched. Strict reads returned all 9,006 Malawi and Uganda rows together.
Each unresolved wave still raised on its own. The new tests also cover
an unexpected arrival, a broken comparison wave and partial coverage.

## §6 Open questions for the human

The Albania panel instruments and the scanned Côte d’Ivoire forms need
independent review before assigning any status. Keep those ten cells
under #2631. Future releases with points require removing stale entries.
