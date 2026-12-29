# Label selection (`labels=`)

Surveys often classify the same thing at two resolutions: a canonical one the
library harmonizes across countries, and a finer one the producer actually
recorded. `labels=` lets a caller ask for the finer one at query time, without
the canonical vocabulary ever changing.

## The problem it exists for

Iraq's IHSES 2006-07 stratifies every household into a settlement tier. The
library delivers the canonical binary. Measured, cold, on the shipped data
(17,822 households; `strata` is the raw `xstrat`, whose suffix is the tier):

| raw tier | households | delivered `Rural` |
|---|---:|---|
| `urban center` | 5,413 | Urban |
| `other urban` | 5,736 | Urban |
| `al-karekh` (Baghdad) | 314 | Urban |
| `al-rasafah` (Baghdad) | 318 | Urban |
| `al-sader` (Baghdad) | 321 | Urban |
| `extra` | 92 | Urban |
| `rural` | 5,628 | Rural |

Seven tiers become two values; 12,194 households land in one bucket. The
canonical fold is right — `Rural ∈ {Urban, Rural}` is what makes the column
comparable across 47 countries — but the detail should not be *unreachable*.

The same shape recurs in Ethiopia ESS2/ESS3 (large town / small town),
Mali (Bamako / autre urbain / rural), Niger (Communauté Urbaine / urbain /
rural) and Kazakhstan 1996 — see the corpus-wide audit in
[#682], class A.

And a shared *vocabulary* would not fix it. A later corpus sweep ([#704]) found
that what defeats cross-country settlement harmonisation is variation in the
**entity being classified** — locality vs. enumeration area vs. commune — not
variation in the population threshold. Two surveys can agree on the word "town"
and still be classifying different objects. That is an argument for exactly
this design: a per-country label column, selected by name at query time, with
no pretence that one country's ladder means the same thing as another's. The
canonical binary stays the only cross-country claim the library makes.

`labels=` is the query-time escape hatch: the canonical value stays canonical,
and a caller who wants the tier asks for it.

```python
import lsms_library as ll

c = ll.Country('Someland')
c.sample()['Rural'].unique()
# array(['Urban', 'Rural'], dtype=object)                      canonical

c.sample(labels={'Rural': 'Settlement'})['Rural'].unique()
# array(['City', 'Large Town', 'Medium Town', 'Small Town',
#        'Large Village', 'Small Village', 'Other'], dtype=object)
```

**No country is wired for this yet.** This page documents the core mechanism
and how to curate a table for it; the per-country wiring is separate work. Note
in particular that Iraq's `Rural` currently comes from an inline `mapping:`
dict in its wave `data_info.yml`, not from a `categorical_mapping.org` table —
using this mechanism there means moving that decode into a table (see
*Curating a table* below).

## The two forms

| form | targets | applied by |
|---|---|---|
| `labels='Aggregate'` (scalar) | the `j` index level, and **only** `j` | `Country._relabel_j`, on the finished frame |
| `labels={'Rural': 'Settlement'}` (dict) | any column or index level, named explicitly | `Country._apply_categorical_mappings`, at the raw code |

A scalar renames `j` from
`Preferred Label` to `<variant> Label` and, for `food_expenditures` /
`food_quantities`, re-aggregates. It never touches a column, even on a table
that has a mapped one.

A dict names its targets. Keys match columns and index levels
case-insensitively. The variant resolves to the `'<variant> Label'` column of
the same-named `categorical_mapping` table, falling back to a bare
`'<variant>'` — the same rule the scalar form uses.

The key `'j'` in a dict is routed to the scalar behaviour, so
`labels={'j': 'Aggregate'}` and `labels='Aggregate'` are one request and there
is exactly one mechanism per face. The two compose:
`labels={'j': 'Aggregate', 'Rural': 'Settlement'}`.

## Scalar food-label contract (GH #787)

For the eight ISA panels, see [Aggregate food labels](isa-food-aggregate.md)
for the questionnaire bundles, crop matches and limits on comparisons.

`None`, `'Preferred'`, and `'Preferred Label'` return the original frame without
reordering. Other strings resolve the suffixed `'<variant> Label'` first,
then the bare column name; either spelling can be requested. Numeric target
columns (including bool and nullable integer columns) raise
`LabelUnavailableError`: codes are not a label vocabulary. String-typed code
columns remain accepted. Feature applies its existing Contract B degradation
to an unavailable or refused target.

Blank keys and targets are excluded from the rename map. A non-null `j` not in
that map remains unchanged, with `LabelPassThroughWarning` and
`result.attrs['labels_unmatched']` carrying `labels`, `column`, `n_unmatched`,
`n_values`, `rows`, `row_share`, and `examples`. In the October 14, 2026
review at `6922c077a`, `Country('Malawi').food_expenditures(labels='2004-05')`
left 32 of 147 foods unrenamed on 42,206 expenditure rows (6.2%).
Here `'2004-05'` selects the label vocabulary, not the survey waves.
[Review results](https://github.com/ligon/LSMS_Library/blob/75a4497447b981471580cad7f51bbbaff47603a4/slurm_logs/backlog_review_2026-10-14/verdicts/labels-relabel-787.md#L8).

A cell holding `x` or `---` is a missing label too (maintainer ruling,
2026-12-23). Mali's wave columns (in `harmonize_food`, `u`,
`harmonize_input`, `harmonize_labor_source` and `harmonize_industry`; which
waves each has differs by table) hold `x` where an item occurs in that wave
and `---` where it does not; neither is a label. In the scalar form
such a cell is excluded like a blank, so the item keeps its Preferred Label
and is reported: `Country('Mali').food_acquired(labels='2018-19')` is the
Preferred view with every food in `labels_unmatched`, where it used to rename
every food of that wave to `x`. In the dictionary form
(`labels={'u': '2018-19'}`) a marker or a null target serves the item's
Preferred Label; it used to serve `x`, or NaN for `---` (the org reader reads
`---` as NaN). By the maintainer's ruling of 2026-12-23, any missing label
in the dictionary form serves the Preferred Label, in every country, so every
other null target does too, where it used to serve NaN: a blank cell in a
numeric column, and a key the merged table has no cell for in the column (a
key the cross-country table adds). Measured on `food_acquired`: Niger's
`u` under `Code`, 20,080 rows now `Gramme`, `Autre`, `Sac de 50 kg` or
`Sac de 100 kg`, so that column then mixes numbers and names (numeric codes
for the units that have one, Preferred Labels for those that do not); and
Tanzania's `u` under each of its three wave columns, 305,975 rows of `Kg`, a
key from the global `u` table. A blank cell read as `''` is served as `''`,
as before. The dictionary form has no pass-through report. The rule is
applied after the mapper, in `_finalize_result`, because the mapper is in the
EHCVM build closure (a no-op inside it moves 197 of 575 table hashes); the
change moves none.

Set `LSMS_LABELS_STRICT=1` (also `true` or `yes`) to raise
`LabelPassThroughError` before renaming or summing. Null `j` is handled by the
null-index audit instead. Fully covered crosswalks emit no pass-through report.

The unmatched attrs survive Country reaggregation and the multi-country
`Feature` concat. On a `Feature` result the report is keyed by country,
`result.attrs['labels_unmatched'] == {country: report}`, one entry per *kept*
country that passed a `j` through; a fully matched country, and a country
dropped under Contract B (listed in `attrs['labels_unavailable']`), contribute
no entry.

This is a **shape change** for a `Feature` result that keeps only one country.
Before #787 item 3, a concat of one frame preserved that frame's `attrs`, so
such a result carried the *flat* Country report (`{'labels': …, 'n_unmatched':
…, …}`). It now carries `{country: report}`, so code that read the flat keys
off a `Feature` result must index by country first. What the carrier *fixes*
is the case of two or more kept countries whose reports differ, including
when one of them has no report: there the concat dropped `attrs` entirely
and the report was lost.

In the October 17, 2026 comparison recorded at `801e276d9`,
`Feature('food_prices')(['Malawi', 'Ethiopia'], labels='2004-05')` with
default units (`kgvalue`) kept only Malawi because Ethiopia lacked that
label variant. Before the fix it carried the flat Malawi report (32 of 147
foods, 42,240 price rows), and after the fix it carried the same counts under
`{'Malawi': …}`. The price accessor filters unpriceable rows and keeps the
unit in its grain, unlike the expenditure accessor above. Both counts are
historical examples, not current totals.
[Before-and-after comparison](https://github.com/ligon/LSMS_Library/commit/801e276d9f1217f22859f2c5aedf48dcad8acf74).

An example with more than one kept country is
`Feature('food_prices')(['Malawi', 'Uganda', 'Nigeria'], labels='Aggregate')`.
Measured 2026-11-04, Malawi and Uganda match every label and Nigeria passes 3 of 121
through (`Groundnuts`, `Maize (shelled)`, `Pepper`; 11,649 rows, 2.4%), so it
carries `{'Nigeria': …}`. (Since GH #1537 all three are curated: `Groundnuts`
and `Maize (shelled)` on 2026-11-08, `Pepper` -> `Fresh Pepper` on 2026-11-13,
after every served `Pepper` row was traced to code 76; the 2026-11-04 count is
kept as measured.) When this section was written all three matched, so
the evidence for the fix is the synthetic two-country tests in
`tests/test_feature_attrs_carriers.py::TestLabelsUnmatchedSurvivesAssembly`.
Four of its five tests fail on the pre-fix `feature.py`; the fifth,
`test_no_labels_no_key`, is a control that passes either way.

A Preferred Label with more than one distinct target in the requested
column (after the blank/marker filter) is **refused unconditionally** with
`LabelAmbiguousError` (GH #787 and #926; maintainer ruling 2026-12-27,
superseding R15 (a)). Scalar `labels=` operates on an already-harmonised `j`
axis keyed by `Preferred Label`, so the target column must be a well-defined
function of the served `Preferred Label` values (such as `'Aggregate'`,
`'Demand'`, or `'GD Category'`). Inverting a many-to-one raw or per-wave
provenance column (`'Original'`, string `'Code'`, `'2016Q1'`) cannot recover
each row's original raw spelling once items have folded into `Preferred Label`,
and choosing by table row order would fabricate labels. `err.report` on the
raised `LabelAmbiguousError` carries `labels`, `column`, `n_ambiguous`,
`n_values`, `rows`, `row_share`, `n_table_ambiguous` and `ambiguous` (mapping
each served ambiguous Preferred Label to `served` [last-row candidate],
`targets` in table order, and `rows`). Conflicts confined to Preferred Labels
not present in the served frame remain silent. `LabelAmbiguousError` is a
sibling of `LabelPassThroughError` (both subclass `RuntimeError` outside
`_GENERIC_BUILD_FAILURES`), not a subclass.

The config census at `a5dd9448d` counted Preferred Labels with more than one
target per text column: Niger `Original` 153, Burkina Faso `Original` 73,
Mali `Code` 69, Nigeria `Aggregate` 1 (and its wave columns `2011Q1` 37,
`2013Q1` 40, `2016Q1` 42, `2019Q1` 42 and `2012Q3` 1),
Ethiopia `2015-16` 1, Malawi `2016-17` 1, Uganda and Tanzania 0. Most are
several raw spellings of one Preferred Label, reversed into a display
column. Niger's 49 curated damaged keys are kept by the ruling for forward
lookup (`Original Label -> Preferred Label`) and older-wave NSU stem matching,
while reversing `labels='Original'` on served ambiguous labels is refused with
`LabelAmbiguousError`. At that commit the one conflict on a curated bucket column was
Nigeria's `Unground Ogbono` (food code 142 `Unground Ogbono`, crop code 3190
`Ogbono`); `tests/test_food_labels.py` keeps it as a fixture case.
Mali's `Code` has 71 such labels since 2026-12-24, tea among them: the household
and market forms of 2014-15 spell `Thé` differently from the later waves. The
report counts every row of the name, so the 11,631 tea rows of 2018-19 and
2021-22 in `food_acquired` are in it with the 4,062 of 2014-15, although their
label has not changed.
Per-country curation remains open under #787.
Reaggregation can sum an unmatched label into a target with the same spelling,
so inspect the warning before using the result.

### Nigeria's two optional food groupings (GH #2325 and #2654)

Both `labels='Demand'` and `labels='Aggregate'` keep the separate forms
of fish and okra. The [ISA food guide](isa-food-aggregate.md) describes
the country comparisons behind the revised Aggregate column.

```python
ng = ll.Country('Nigeria')
ng.food_expenditures(labels='Demand')
```

The Demand grouping stays as published under GH #2325. It puts
`Pepper` (all the first three visits recorded) and `Fresh Pepper` under
`Pepper (fresh or unspecified)`. Aggregate calls both `Fresh Pepper`.
Demand pools varieties of rice, gari and several crop forms that
Aggregate now distinguishes. Aggregate joins goat with mutton and
bottled with sachet water. Demand keeps those four answers distinct.

Every grouping preserves each household-visit's expenditure total.
Other countries lack a Demand column, so `Feature` drops them with
a warning when asked for that grouping.

The same grouping also applies to the `crop` level of `crop_production` and
`plot_inputs` (GH #1964). For instance, `labels='Demand'` groups
`Groundnuts (unshelled)` and `Groundnuts (shelled)` as `Groundnuts`.
It changes the label on 25,210 of Nigeria’s 66,120 crop production rows.
The crop recorded as "Okro" already has the preferred label `Okra--fresh`,
which Demand keeps. The name alone tells you nothing about the reported form.

Cowpeas need care in every grouping. Households report `Brown beans` and `White beans`
separately, while the 2011Q1 and 2013Q1 price lists have one item for both, served as
`Cowpeas (brown or white)`. Compare that price with the two household beans taken
together, not with either one.

## Which decode path this extends — and which three it does not

A raw survey code becomes a label by one of **four** routes. `labels=` extends
only the first.

1. **Auto-dispatch on a name match** — a `categorical_mapping` table whose name
   matches a column or index level (case-insensitively) and which has a
   `Preferred Label` column. Applied in `Country._apply_categorical_mappings`.
   **This is the one `labels=` extends.**
2. **An explicit `mappings:` key** in a wave's `data_info.yml`, for a table
   whose name does *not* match the target (`harmonize_food` → `j`). Rare — two
   occurrences in the corpus.
3. **Direct Python consumption** — `tools.code_label_map('rural', …)` in a
   wave's `mapping.py`, consumed by that wave's own formatter. This is where
   GhanaLSS GLSS3/GLSS4 `Rural` actually comes from
   (`GhanaLSS/1991-92/_/mapping.py`, `1998-99/_/mapping.py`).
4. **An inline `mapping:` dict** under a `myvars` entry in a wave's
   `data_info.yml` — Iraq's `Rural`, Malawi's housing columns.

Routes 2–4 are untouched by this change and remain the right tool where they
are used. A country that wants query-time selection has to move the decode to
route 1.

**Scope: route 1 is country ∪ global, never wave.**
`_apply_categorical_mappings` reads `Country.categorical_mapping`, which merges
`lsms_library/categorical_mapping/*.org` with the country's
`_/categorical_mapping.org` — and never opens a wave directory. A table in
`{country}/{wave}/_/categorical_mapping.org` is visible to
`Wave.categorical_mapping` but is **not** auto-applied to a `Country(...)`
read, with or without `labels=`.

## Curating a table for it

Add a label column to the country's `categorical_mapping.org` table. `Code`
stays first, `Preferred Label` stays canonical:

```org
#+name: Rural
| Code | Preferred Label | Settlement Label |
|------+-----------------+------------------|
|    1 | Urban           | City             |
|    2 | Urban           | Large Town       |
|    3 | Urban           | Medium Town      |
|    4 | Rural           | Small Town       |
|    5 | Rural           | Large Village    |
|    6 | Rural           | Small Village    |
|    7 | Rural           | Other            |
```

Nothing else is needed: the auto-dispatch already applies a table whose name
matches a column or index level. Default reads are unaffected — they still
resolve `Code → Preferred Label`.

Two rules about that table:

- **Keep the code column first.** The key column is "the first column that is
  neither `Preferred Label` nor the requested variant". Reordering it so a
  label column comes first makes the *default* mapping key on the wrong column
  and silently decode nothing. This is pre-existing and unguarded; it is pinned
  by `tests/test_label_selection.py::test_source_cols_ordering_is_the_key_column`.
- **A `Code`-keyed table belongs at country or wave scope, never global.** Codes
  are survey-specific — Iraq's `1` is not Ghana's `1` — and
  `_augment_numeric_code_keys` additionally registers `'1'` / `'1.0'`, widening
  the blast radius. The global tables under `lsms_library/categorical_mapping/`
  are label-keyed (`Alternate Spelling`, `Original Label`) for this reason. The
  one exception is `ehcvm_units.org`, defensible because EHCVM is a single
  multi-country instrument with one shared code list. No assertion enforces
  this yet.

## Errors

| situation | raises | `Feature` behaviour |
|---|---|---|
| country curates no such mapping table, or no such label column | `LabelUnavailableError` (a `KeyError` subclass) | drops the country, one aggregated warning, `df.attrs['labels_unavailable']` |
| the result has no such column or index level | `LabelUnavailableError` | **same** — drops the country |
| table exists but has no `Preferred Label`, or no key column left | plain `KeyError` | surfaces as a per-country "Failed to load" warning |
| `labels=` is neither a `str` nor a dict, or a dict value is not a `str` | `TypeError` | as above |

The distinction that matters is **absence vs. defect**. *Missing curation* — a
country that curates no such label column, or has no such column at all — is a
normal state of the corpus, and `Feature` degrades over it. A *malformed table*
is a defect in curated config, and stays loud.

The first two rows are deliberately one case. A caller cannot tell them apart:
`Rural` is not a required column of `sample` — "many countries' sample table
carries only (v, weight, strata) and has no urban/rural indicator at all"
(`lsms_library/data_info.yml`) — so a country lacking the column is a coverage
fact about that country, exactly like a country lacking the label variant. A
column that genuinely *is* declared required going missing is the business of
the required-column guards (`Country._assert_built_required_columns`, the
`grab_data` dropped-sub-df guard), which fire on the build path and say so
loudly; it is not `labels=`'s job to re-report it.

### Why the scalar form's "no `j`" case is *not* the same

`_relabel_j` still raises a plain `KeyError` when the result has no `j` index
level, and that asymmetry is intentional:

- A **dict** names its target, and the target it names is typically an
  *optional* column. Its absence is a coverage fact — missing curation.
- A **scalar** names no target. `j` is implicit, and it is implicit because the
  caller is asking for a *food* relabel. `j` is required on every table that has
  one, so a food table without `j` is a structural defect of the frame, not a
  country that never curated something. Degrading it would drop the country
  from a `Feature` assembly under a warning naming the wrong cause.

That branch is also near-unreachable: the registered-table path guards the call
with `if 'j' in result.index.names`, and the derived-food path only reaches it
for tables that have `j` by construction. It is a defensive guard, and
weakening a defensive guard to match an unrelated case buys nothing. Pinned by
`test_relabel_j_no_j_level_stays_a_plain_keyerror`.

### A table that spells `j` as `crop` (GH #1964)

`crop_production` and `plot_inputs` index crops by a level most countries
call `crop`, which `Index Info: level_aliases` maps to `j` (`Feature` renames
it on assembly). Until GH #1964 the relabel looked only for `j`, so
`labels='Aggregate'` was silently ignored there, at both `Country` and
`Feature` level (Nigeria served its 77 Preferred crop labels unchanged).
Since the ruling of 2026-12-21, `labels=` relabels the declared alias through
the same contract, from the same food label table: the level keeps its
country name (`crop`) on a `Country` call; a crop the column does not label
passes through with `LabelPassThroughWarning`; a country without the column
raises `LabelUnavailableError`, and `Feature` drops it under Contract B.

Unlike `food_acquired`, these two tables then merge the rows the relabel puts
on one key (the served index, plus `u` where `u` is a column), by the
maintainer's rulings of 2026-12-21 and 2026-12-22
(`lsms_library/_relabel_sum.py`). Rows of distinct source crops that differ
only in columns declared `additive: true` in `data_info.yml` are summed
(`min_count=1`, so a column blank in every row stays blank), and stamped
`::<table>::relabel-sum` where two or more recorded values were added. Rows
that agree in every column are summed the same way (ruling 2026-12-22): they
are two records that happen to agree, not one record entered twice. The
`::<table>::relabel-dedup` keys of 2026-12-21, which served such rows once,
are retired. `crop_production`'s `Area_ha` is additive (ruling 2026-12-22), so
two crops' areas add with their harvests, and a yield is kept. Any other
group, a missing value against a recorded one included, is left as the
relabel served it, on a repeated index, and every call that serves such a
group warns `LabelCollisionWarning` (ruling 2026-12-21; its own class, with no
strict lever), naming the country, table and each wave with its number of
groups. So does a group in which one source crop is on two or more rows
beside another crop: summing it would also merge rows the relabel did not
put together, so it is left and counted as `left_mixed`. A key repeated by
one source crop alone was not made by the relabel; it is counted as
`left_one_source_crop` and does not warn. `attrs['labels_collisions']`
counts the summed (`summed_identical` among them) and the left per country,
table and wave, and survives `Feature`. A frame without `labels=` is unchanged, and no cache hash moves
(read path only). Pinned by `tests/test_gh1964_crop_labels.py` and
`tests/test_gh1964_relabel_sum.py`.

So a real `Feature` call keeps several countries that pass labels through,
and the pass-through report, keyed by country, carries all of them:
`Feature('crop_production')(labels='Aggregate')` kept GhanaLSS and Uganda
with unmatched labels before this change (at `5b50bfdea`), and keeps Malawi
beside them since. Nigeria remains in the result and has no unmatched crop
labels since GH #2374. A matched label can have the same spelling under both
groupings.

`Area_ha` is additive only where it is each crop's own area. EthiopiaRHS's is
each crop's share of its plots: its land roster divides an intercropped
plot's area equally among the crops. Its table has no plot level, so a
summed area can be checked only against the household's land, and only in
1994a, the one wave with plot areas: no crop line exceeds its household's
land, and a household's lines total a median 0.77 of it and exceed it in 4
of 1,369 households, by at most 0.125 ha. One summed group exceeds its
household's land, in one of those 4 households, and is served as summed
(maintainer ruling, 2026-12-22: no cap, no blank). GhanaLSS 1987-88 and 1988-89 (Q2, acres
harvested) overlap where a household intercrops: its crop areas sum to a
median 2.0 times its farmed acres where any line is intercropped, 1.0 where
none is. No label column gives two GhanaLSS crops
one label (measured 2026-12-22, and pinned on the config), so none of its
areas is summed; a crosswalk edit that bucketed two of its crops would sum
them.

Measured on a warm root, `labels='Aggregate'` (base `4eb1cf2ea`): Nigeria
relabels 25,587 of 66,090 `crop_production` rows (77 crop values become 73;
5 crops, 7 rows, pass through) and 23,681 of 96,620 `plot_inputs` rows;
Malawi relabels 78,762 and 79,111 rows (both re-counted cold on 2026-12-23,
with no null crop on either side). After GH #2374 named the last raw crop
codes and before GH #2654, Nigeria relabelled 25,591 of 66,120
`crop_production` rows (76 crop values became 72). All 76 matched. With
the fertilizer revisions in #2433, Aggregate relabelled 24,214 of 95,601
`plot_inputs` rows (69 values became 65). Only the 36,559
`(not crop-specific)` rows passed through (measured 2026-12-25).

Under GH #2654, Nigeria retains all 76 crop labels in 66,120 production
rows and all 69 names in 97,179 plot input rows. One name covering 38,137
input rows still passes through. Every production name matches.

Benin, Cote d'Ivoire, Guinea-Bissau, Senegal and Togo lacked an
Aggregate column in that comparison. Burkina Faso, Ethiopia, Mali,
Niger and Tanzania gained the column under GH #2654. A harvest name
outside the food dictionary still passes through with a warning.
The [ISA guide](isa-food-aggregate.md) lists literal matches and the
different spellings to expect across countries.

Two crops of one key do occur. Measured cold in private roots under the
2026-12-22 rules (on development `dec18ef52`, before and after the build): EthiopiaRHS's
`crop_production`, which has no plot level, has 2,965 groups under
`Aggregate`, all summed, 125 of them identical, so its 17,523 rows are
served as 14,023 on a unique index. Under the 2026-12-21 rules 2,330 of them
were left, all because `Area_ha` differed, and 125 were served once.
On that build Nigeria's `plot_inputs` has 2 groups. Seed
of `Maize` and `Maize (unshelled, on the cob)` on one plot differ in
`Purchased` and are left; the two forms of groundnut on another are summed.
`Feature` promotes Nigeria's `u` from a column into the index and collapses the
left group with a `GrainCollapseWarning`, so under `LSMS_GRAIN_STRICT=1` it
drops Nigeria's `plot_inputs` there, and keeps its `crop_production`, which
repeats no key. Both groups are seed lines. The Nigeria seed-line change
(issue 2351) gives each seed line a key of its own, so with it Nigeria's
`plot_inputs` forms no group under `Aggregate`. Uganda's `plot_inputs` has 69 groups: 68 summed, 66 of them
identical rows whose additive values are all blank, so they keep their
values and carry no key, and 1 left. A group left on a table whose index
`Feature` need not align is served on a repeated index, and `Feature` does
not collapse it: Uganda's `crop_production` leaves 2 (`Unit_sold` and
`KgFactor` differ). Beside another country, `Feature` excludes EthiopiaRHS
for its index shape, which has no plot level, with or without `labels=`. Until the 2026-12-21 ruling nothing warned there;
now `LabelCollisionWarning` does, on the `Country` call and on `Feature`
alike. Each country's `CONTENTS.org` records its groups.

---

# Design note: why the mapping site, and not `_relabel_j`

*This section exists so the implementation is not "simplified" back into a bug.
Both proofs below are reproducible in about ten lines.*

## 1. `Preferred Label` is the wrong key for a coarse→fine map

`_relabel_j` builds its rename dict like this (`country.py`):

```python
pairs = table[['Preferred Label', target]].dropna()
rdict = {k: v for k, v in zip(pairs['Preferred Label'], pairs[target])
         if str(k).strip() != '' and str(v).strip() != ''}
```

That is sound for food, where the relation is **fine → coarse**: each item has
exactly one `Preferred Label`, so canonical → variant is a *function* and can be
applied to the finished frame.

A settlement ladder runs the other way — **coarse → fine**. `Preferred Label`
has two distinct values against a seven-rung ladder, so the dict comprehension is
last-row-wins:

```python
{'Urban': 'Medium Town', 'Rural': 'Other'}
```

Two entries for seven rungs, and both of them arbitrary. There is no way to
repair this at the output, because by then the raw code has already been
collapsed onto `Preferred Label` by `_apply_categorical_mappings` and the fine
information is *gone from the frame*.

So the selection has to happen where the raw code still exists — at the mapping
site — by choosing **which label column that raw code resolves to**:

```python
{1: 'City', 2: 'Large Town', 3: 'Medium Town', 4: 'Small Town',
 5: 'Large Village', 6: 'Small Village', 7: 'Other'}
```

Seven entries, information-preserving, because the key (`Code`) is unique.

`_relabel_j` therefore remains the finished-frame mechanism for food labels.
Its #787 diagnostics do not recover raw-code detail after a coarse fold.

## 2. Why one hop of the plumbing is a ContextVar and not a parameter

`_finalize_result` and `_apply_categorical_mappings` both take an explicit
`labels=`. The remaining hop — from the generated `method()` down to the
`_finalize_result` calls that happen *inside* `_aggregate_wave_data` — does not,
and that is deliberate.

`_aggregate_wave_data` carries `@build_transform()`. Its **source AST** is folded
into `build_transforms_fingerprint`, which is folded into every
`lsms_cache_hash`. Measured, on `development`, by adding a single defaulted
keyword argument to its signature and changing nothing else:

| `build_transforms_fingerprint(table)` | before | after one defaulted kwarg |
|---|---|---|
| `None` (all tables) | `8bc39689…` | `ace7b84a…` |
| `sample` / `cluster_features` / `household_roster` | `1acba6d6…` | `a1aca3bd…` |

Every cached parquet in the corpus would grade `stale` and rebuild — for a
feature that runs *after* the cache read and cannot change a single cached byte.
That is precisely the over-invalidation `_EXCLUDED_CALLABLES` exists to prevent;
`_finalize_result` is already in it, "READ-path: re-applied on every read AFTER
the cache".

So the request travels in a `ContextVar` (`_LABEL_SELECTION`), and the value
stored is `(method_name, {target: variant})`. **The method name is load-bearing,
not decoration.** `_finalize_result` re-enters itself: `_join_v_from_sample`
fetches `sample()` from inside the finalize of some other table, and
`_location_lookup` does the same for `cluster_features`. Without the check, a
selection requested for one table would be applied to another table fetched
underneath it — and worse, an error raised inside that nested read is swallowed
by `_join_v_from_sample`'s `except (…, KeyError, …)`, so the `v` join would
silently vanish.

Verification, both ways:

- `tests/test_label_selection.py::test_label_selection_is_outside_the_build_fingerprint`
  walks the real `@build_transform` closure and asserts
  `_apply_categorical_mappings`, `_finalize_result`, `_relabel_j` and
  `Country.__getattr__` are not in it. If a refactor drags them in, that test
  fails — which is the warning.
- Measured end to end on twelve real `(country, table)` cells across eight
  countries (Uganda, Malawi, GhanaLSS, Guyana, Nigeria, Tanzania, Ethiopia):
  every `Country._table_cache_hash` is byte-identical before and after this
  change.

## 3. What this change is not

- It does **not** change any default read. `_apply_categorical_mappings` with
  `labels=None` is the historical code path; the only structural edit is that
  key-column selection now also excludes the requested target, which is a
  provable no-op when the target *is* `Preferred Label`.
- It does **not** wire any country.
- It does **not** touch `_relabel_j`. Uganda's food numbers were re-measured
  cold before and after: `food_expenditures`, `food_quantities`, `food_prices`
  and `food_acquired`, each at `labels='Preferred'` and `labels='Aggregate'` —
  identical row counts, distinct-`j` counts and column sums.
- It does **not** fix two known defects in the same neighbourhood, deliberately:
  [#693] (`#+begin_example` blocks in a global `.org` parse as live tables) and
  [#694] (`_apply_categorical_mappings` nulls non-string values through an
  unguarded `.str.strip()`). The selection path reuses the *same* strip call, so
  it neither worsens nor fixes #694; #693 concerns label-keyed housing templates,
  whose key-column resolution is unchanged here.

[#682]: https://github.com/ligon/LSMS_Library/pull/682
[#693]: https://github.com/ligon/LSMS_Library/issues/693
[#694]: https://github.com/ligon/LSMS_Library/issues/694
[#704]: https://github.com/ligon/LSMS_Library/pull/704

## A worked example: relationship labels across survey waves

Survey instruments change between waves. GhanaLSS's roster used fourteen
relationship codes in 1987-89, nine in 1991-99 (siblings, nieces and all
in-laws folded into one "relative of head or spouse" code) and ten to eleven
from 2005 on (no tenant code; parents-in-law inside the parent code). The
country's `relationship` table therefore carries **two** label variants:

```python
import lsms_library as ll
gh = ll.Country('GhanaLSS')
gh.household_roster()                                          # Preferred: the 15-label Ghana vocabulary
gh.household_roster(labels={'Relationship': 'Comparable'})     # the 8 categories every wave asked
```

`Preferred` keeps every distinction some wave made (`Sibling`, `Niece/nephew`,
`Parent-in-law`, `Child-in-law`, `Tenant`, `Adopted/foster/stepchild`, ...);
`Comparable` is the common denominator for pooling waves -- Head, Spouse,
Child, Grandchild, Parent, Other relative, Non-relative, Servant -- and
GhanaSPS carries the same two columns, so the two Ghana surveys pool too.
Because categorical mappings run *before* kinship expansion, the selected
label is what `Generation` / `Distance` / `Affinity` are derived from: a
GLSS1 sibling read through `Comparable` is an `Other relative` with null
generation and distance, exactly as GLSS3+ recorded it. The residual
imbalance no relabelling removes is stated in `GhanaLSS/_/CONTENTS.org`
(GLSS3/4's `Parent` excludes parents-in-law; every other wave's includes
them).
