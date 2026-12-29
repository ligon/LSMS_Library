# GH #905 — food acquisition sums in three single-wave surveys

Search tier is git, ripgrep and Python AST. The shared prior-art skill was
unavailable in the dispatch home. This record follows README.md, TEMPLATE.md
and STANDING.md. Base commit is 60ea6d4430acec0672b92e2dcdf0c9ac17ee74ee.
Paths in the first three rows below are relative to lsms_library/countries.

## §1 Task

Reduce callback cost for the two additive measures in the three registered
food_acquired wave scripts. Compare each with its own unmodified base. Keep
the grouping, collection window, sources, missingness and prices intact.

## §2 Existing machinery

| Code at base | Role | Decision |
|---|---|---|
| Cambodia/2019-20/_/food_acquired.py:45–106 | Numeric Code mapping, value-share split, positive rows, two named sums | Change only the last aggregation |
| Serbia/2007/_/food_acquired.py:71–133 | mapping.i, seven ordered daily triples, source flags, sums and daily median | Keep the diary order and Price |
| Guatemala/2000/_/food_acquired.py:78–157 | Categorical item mapping, pounds, missing obtained value and Price, purchase median | Preserve default groupby null-key exclusion |
| lsms_library/build_transforms.py:144–216 and tests/test_gh905_vectorised_min_count_sum.py | Existing canonical tail changes filtering and uses a mean | Reuse the numerical bound, never substitute this pipeline |
| .coder/ledger/905-mali-eaci-purchase-sums.md and 905-tanzania-public-extraction.md | Singleton precedent and signed cancellation failure | Preserve the scalar accumulation order for repeated keys |
| lsms_library/country.py:2475,3061,3886,5017,6298,6939,7295 and local_tools.py:2419,4555 | Both cache levels, read-time cluster join, framework IO | Reuse unchanged |

History through base shows all three callbacks still present since 8ec0bab4e.
The December decisions on valuation (#2084), core additive collapse (#2104)
and wave provenance (#2079) do not replace the wave producers' reducers.

## §3 Definitions and conventions

Inherit STANDING.md §3, CLAUDE.md sections on derived tables and sample,
lsms_library/data_info.yml:122,4203 and each country's _/data_scheme.yml.
Read all three _/CONTENTS.org files including task states. Cambodia's #108
split allocates one quantity across two values. Serbia's #770 currency rows
can lack quantity. Its product key avoids the pipe in YUSCII. Guatemala's
Chapter 12 uses actual 15-day recall (#578), with no obtained expense.
The current scripts and Makefiles supersede some historical prose about
join keys and producers. Keep the original mappings and calls intact.

## §4 Invariants

STANDING.md §4 applies. Retain the sorted five-level wave keys, including
null keys in Cambodia and Serbia, and let the framework add v. Match all
axis metadata, dtypes, attributes, masks, warnings and error behavior.
Compare every finite result within four ULP without excluding cancellation
or tiny values. Check the sign of infinity and zero. Never replace missing
amounts by zero or substitute summed unit values for medians.

## §5 Reuse decision

Use pandas grouping and the original Series.sum(min_count=1) for cases where
a grouped sum can change semantics. Limit any new logic to the three wave
tails. Test the actual scripts with invented sources and compare the old
and new paths. Measure hash changes across their registered tables because
Wave._input_hash folds every local Python module. Keep previous oracles
and all framework code unchanged.

## §6 Open questions

No scientific decision is requested. Held-source comparison and timing
require the coordinator's authorized private reader.

### Phase 3 — verification

Pending the focused equivalence, performance and cache probes.
