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
| lsms_library/build_transforms.py:144–220 and tests/test_gh905_vectorised_min_count_sum.py | Existing canonical tail changes filtering and uses a mean | Reuse the numerical bound, never substitute this pipeline |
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

Use pandas grouped sums for native integers and float32 / float64 singletons.
Use the original Series.sum(min_count=1) for every repeated float key, in
source order, to preserve cancellation and overflow behavior. Keep scalar
aggregation for the other dtypes. For instance, a grouped all-null boolean
can change to Int64. Use ngroup positions for both repeated-row selection
and replacement so the wave's null-key policy applies at both steps. Keep
the reduction local to each hashed wave script. No shared import, historical
oracle, mapping or framework change.

## §6 Open questions

No scientific decision is requested. Held-source comparison and timing
require the coordinator's authorized private reader.

### Phase 3 — verification at 28b27a006

- The 93 new cases in tests/test_gh905_foodfast.py and 13 existing #905
  and #783 controls passed with no skips. An additional 1,728 source-free
  comparisons against the exact base expressions covered 18 dtypes. Frames
  and warning sequences matched, with 0 ULP movement. A plain grouped sum
  failed both the zero and subnormal cancellation controls.
- The static label lookup has 64 distinct keys and targets in Cambodia,
  100 in Serbia and 99 keys for 96 targets in Guatemala. The three pairs
  sharing targets explain how distinct items can meet at a Guatemala key.
  This is a configuration property. The incidence in held data is unknown.
- An offline rehearsal used seven invented Stata inputs, exact before and
  after scripts, isolated L2 roots and the normal Country and Wave routes.
  Cold, warm and forced frames, attrs and sample joins matched. Both cache
  files were reused warm and replaced under LSMS_NO_CACHE. With 5,040
  synthetic households per site and both orders of execution, reducer-only
  median speedups were 61.38–62.46x in Cambodia, 2.47–2.63x in Serbia
  and 5.48–5.54x in Guatemala. A fully repeated floating workload showed
  no consistent benefit. The timings describe the invented mixes only.
- Wave._input_hash (country.py:2588–2617) folds every local Python module.
  All 23 registered wave and country hash pairs moved (8, 8 and 7), as
  did the three food launch keys. The same probe over data_scheme includes
  another four derived names per country. No shared cache was rebuilt.
- Private acceptance still requires separate held-source comparisons,
  diagnostics and timings at each site. The dispatch has no private reader.
