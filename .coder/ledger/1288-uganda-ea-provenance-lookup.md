# Prior-Art Ledger - GH #1288 Uganda EA provenance lookup freshness

Search tier: ripgrep and Git; inherits `STANDING.md`. Hosted parent
`881d9bb0d07ea0af1f80825422c20930fcfe8063`.

## §1 Task, restated

For Uganda's registered Sample EA derivations, a frame provenance or replay
invocation must resolve the same current reviewed Org lookups as a fresh
Wave build. The controlled RED fixture alters Org bytes A to B while
retaining inode, size and mtime. Stock 2009-10 Sample serves and stamps B but
registry calls in the same process retain A. The outcome is a provenance
lookup-lifetime correction, not a change to table inputs, eligibility,
data values, EA meaning, or the framework's module loader.

## §2 Existing machinery

| Machinery | Hosted source and coverage | Decision |
|---|---|---|
| Early frame spelling | Uganda `uganda.py:67–125`, #1133 ledger §3 and `test_uganda_comm_frame_ea.py` scalar cases | Reuse the reviewed 7-to-8 table and exact scalar/row normalization. |
| EA assignment | Uganda `uganda.py:128–160,734–745`, `test_gh1459_uganda_early_ea.py` | Reuse numbered, own-comm and no-label branches, and leave the Wave stamp path intact. |
| Source list and same-household choice | Uganda `uganda.py:748–866`, `test_gh1707_served_corrections.py::TestUgandaRule` | Reuse the cover order, raw household keys, `OriginEaError` and all input columns. Only scope the lookup in the registered frame calls. |
| Org source authority | `local_tools.get_categorical_mapping`, `test_categorical_mapping_resolution.py`; Uganda `_uganda_cover` already uses `countries_root()` | Reuse the same sanctioned table, key/value resolution and formatting, with explicit current Uganda root for provenance. |
| Module lifetime | `derivations._resolve_module` retains registered modules, `local_tools.get_formatting_functions` loads the Wave formatter; derived registry names in Uganda `derivations.yml` | No module-loader/cache API changes. Distinct lifetimes explain stock Wave B versus provenance A, witnessed by the three-key RED packet. |
| Cache verification | `Wave._input_hash`, `Country._table_cache_hash` and the public Wave Sample footer gate | Reuse metadata gates. Quantify country/config key impact privately or mark the broader footprint unmeasured. |

## §3 Definitions and conventions

Uganda `CONTENTS.org` #1133 distinguishes 7-character frame codes from
8-digit original EAs and never guesses unknowns. #1459 numbers frame EAs
where the survey links them, retains a valid unnumbered 8-digit `comm`,
and leaves blanks, unknown seven-character codes and synthetic labels
without an EA. #1536 uses an eligible 2009-10 household's own other-wave
label to fill missing EA only, preferring `comm` covers to 2013-14 and
refusing disagreement. Household and split-off precedence, `v`, the
three provenance keys and committed ID maps retain those definitions.

## §4 Invariants and assumptions

- The process-cached registry module must not make its *Org tables* process
  snapshots. Use one invocation-scoped lookup of each named table at most,
  also sharing the numbering table with linked/own branch classification.
- Leave Wave-facing scalar lookup lifetimes intact. No per-row Org reads,
  general module reload or new mid-call concurrent-edit/ABA guarantee.
- Preserve original input columns, indices, names and attributes with no
  mutation of the caller's input. No ID/grain, key schema, or survey policy.
- Test A/B with invented covers and exact production name resolution. RED
  packet `uganda-1288-org-lookup-check.4w66TwlJ` covers all three registrations,
  both registered derive functions, and Wave hash/output controls.

## §5 Reuse decision

Extract the current raw-to-frame and frame-to-EA scalar logic into shared
private steps. Wave entry points retain their existing cached suppliers.
Frame provenance supplies the same steps with invocation-local lazy table
suppliers through `get_categorical_mapping`. Reuse the labels cached by
those suppliers during the current branch selection or same-household
operation. Keep names, fallback behavior, and loader/registry APIs fixed.

## §6 Open questions for the human

None for this scoped correction. Other countries, mutable root/registry
module lifetimes outside the two Org tables, and mid-call input consensus
are separate questions. Native re-warming is not part of this diagnostic.

Sue
