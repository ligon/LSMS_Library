# #1994 Mali EHCVM Gambiaka rice, 2026-12-16

Search tier was git and ripgrep. GitNexus is unavailable. The base is
`ade1c0a45`. See [STANDING.md](STANDING.md).

## §1 Task

Reconcile the historical rice calculation with stored precision for the
2018–19 records carrying a survey round. Establish how the two similarly
named quantity fields differ. Preserve the existing #1707 no-round guard,
the case-sensitive source binding and the served series.

## §2 Existing machinery

- `Mali/2018-19/_/mapping.py:76–208` uses `rice_ration_rows` and checks the
  guarded block against the wide input before the shared reshape. Its
  `inputs_rice_ration_block` exposes withheld data. Covered by
  `tests/test_gh1707_served_corrections.py`.
- `Mali/2018-19/_/data_info.yml` binds Quantity to `s07bq03a`.
  `ehcvm.py:598–644` supplies the shared same-unit last-purchase valuation.
  The latter is tested by the EHCVM and registered correction tests.
- The tracked audit in
  `slurm_logs/isa_backlog_2026-11-12/scripts/served-corrections-redteam/checks.py:115–126`
  measures agreement using `abs(q3 - 1.4 * hhs) < 1e-9`. It has no separate
  single-precision test or upper-case-B sensitivity.

## §3 Definitions

Use [STANDING.md §§3–4](STANDING.md), `lsms_library/data_info.yml`,
`Mali/_/CONTENTS.org:1074–1098,4273–4319`, and the release identification
in `Mali/2018-19/Documentation/SOURCE.org`. The #1707 selection is the
missing `vague`, with mandatory fingerprint verification. Gambiaka rice
in kg is product 1, unit 100, size 0.

## §4 Invariants

Use the exact source column names. Keep the two inputs separately
recoverable and the shared valuation and #1707 selection intact. For
the welfare join use only grappe, menage and hhsize. Check one-to-one
identity separately inside each round-presence group. Formula agreement
alone does not establish an editing decision.

## §5 Reuse decision

Reuse the real reader, guard and #876 valuation. Extend the historical
diagnosis with exact binary32 and binary64 targets. Add a focused
regression and source-only comparison for the upper-case-B sensitivity,
without making household size a build dependency.

## §6 Remaining decisions

No replacement or exclusion is authorized. The producer's revision order
and any individual editing remain questions unless a direct source
establishes them.
