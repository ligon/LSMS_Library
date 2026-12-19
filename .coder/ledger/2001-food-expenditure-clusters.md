# Prior-art ledger for #2001, 2026-12-16

Search used git and ripgrep. GitNexus was unavailable. References are
relative to development `ade1c0a45` and inherit [STANDING.md](STANDING.md).

## §1 Task

Retain a known acquisition cluster on derived food expenditure rows where
the sample join supplies none. Mali 2018-19 has 27 such rows from three
households. Restore the key without changing membership, weights or amounts.

## §2 Existing machinery

- `lsms_library/country.py:11284–11377` dispatches from the served
  `food_acquired` frame through the transform and finalization. See
  `tests/test_food_expenditure_coverage.py` and `tests/test_recall_period.py`.
- `lsms_library/transformations.py:4033–4054` groups by `(t,i,j,s)`.
  Omitting `v` retains purchases with unknown clusters (#246,
  `tests/test_sample.py::TestUganda2009MarketFallback`).
- `Country._finalize_result` walks panel keys before `_join_v_from_sample`
  (`country.py:5660–5704,4424–4555`). That join normalizes cluster ids with
  `local_tools.format_id`, preserves attrs and retains unmatched households.
  See `tests/test_gh819_vjoin_order.py` and `tests/test_join_v_silent_skip_warn.py`.
- The #1464 household extension in `tests/test_gh1464_burkina_sample_extension.py`
  changes Burkina Faso's sample. Mali has no such sample-extension decision.

## §3 Definitions

Follow [STANDING.md §§3–4](STANDING.md), CLAUDE.md “Derived Tables” and
“sample() and Cluster Identity”, and `lsms_library/data_info.yml:107,242–252`.
`Mali/_/CONTENTS.org:20–27,4273–4297` identifies `grappe` as the cluster and
`(grappe, menage)` as the household. Three households absent from the cover
have food rows as well as the separately withheld #1707 rice records.

## §4 Invariants

Keep the existing sample lookup authoritative. Never pool a household across
waves, guess a cluster from its id or use one of several disagreeing answers.
Keep missing, conflicting and mixed known/unknown evidence unresolved.
Preserve index order, row count, other levels, values, attrs, weight handling,
valuation and #246's missing-key retention. Keep absent axes absent.

## §5 Reuse decision

Reuse the existing acquisition read, expenditure transform and full sample join.
Extend only the generated expenditure route after finalization and before
market or label processing. A new lookup is necessary because the sample join
cannot supply the absent households and grouping by cluster could delete or
split their expenditure. Use the unanimous acquisition cluster for the served
`(t,i)` only when the output cluster is missing. No additional survey read.

## §6 Boundaries

Only `food_expenditures` is in scope. The standalone transform, other derived
tables and the sample design remain unchanged. Test the dispatch with
synthetic adverse cases and reconcile the existing Mali wave via Country and
Feature. No unresolved decision blocks this repair.
