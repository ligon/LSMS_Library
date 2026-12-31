# Panel Data Analysis

Start with the household IDs returned by one country's tables. Check the
survey's panel design before interpreting a shared ID as a returning
household. Some rounds introduce new samples or reuse identifiers.

## Tracking Households Over Time

```python
import lsms_library as ll

uga = ll.Country('Uganda')

# Get food expenditures across all waves
food_exp = uga.food_expenditures()

# Select one household and inspect the rounds in which it has records.
first_id = food_exp.index.get_level_values('i').dropna()[0]
household_over_time = food_exp.xs(first_id, level='i')

# Compare specific waves
wave_2015 = food_exp.xs('2015-16', level='t')
wave_2019 = food_exp.xs('2019-20', level='t')
```

## Panel Attrition

Count distinct household IDs in the roster and compare them with the
IDs present in a particular table. Uganda's producer consumption totals
cover only some rounds.

```python
roster = uga.panel_attrition()
panel = uga.panel_attrition(feature="consumption")
totals = uga.consumption()
assert panel.equals(uga.panel_attrition(feature=totals))
observed = ll.tools.panel_attrition(totals)
assert panel.at['2005-06', '2005-06'] == 0
assert '2005-06' not in observed
```

Read the diagonal as the number of distinct, nonmissing IDs per round.
Above the diagonal, each cell counts IDs in the column round that also
occur in the row round. The lower triangle is blank. Multiple people,
crops or purchases in the same household count once. A zero diagonal
means this table has no usable IDs for that round. You cannot estimate
retention from that round.

Choose a table name from `uga.data_scheme` or supply a DataFrame for
Uganda, for example after filtering it to a particular sample. The
country method uses `uga.waves` by default. The standalone helper
`ll.tools.panel_attrition(totals)` uses only the rounds present in
`totals`, in order of appearance.

If you request only rounds missing from a table, a country script may
need to read the full table first. Only the requested rounds appear in
the result. To control which data are read, pass an existing DataFrame.

Both forms accept columns or named index levels for the round `t` and
the ID (`i` by default). Use `index="v"` to compare cluster IDs where
available. Give `waves` in the order you want to compare. The first
occurrence of each requested round determines its position.
`return_ids=True` also returns the sets of matching IDs keyed by
`(row_round, column_round)`.

By default, split households with new IDs count as new. Use
`split_households_new_sample=False` only where the survey encodes
splits with underscore suffixes. For example, `H_1_2` can match
`H_1` or `H` in the row round and counts once in that comparison.
Several children can match one parent, so this count can exceed
the number of households in the row round. Fresh IDs without a
link to the original household need a separate crosswalk.

## Cluster Locations

`cluster_features` serves one coordinate pair per cluster and round. It is one
household's pair, not an average. For some waves you can see how many households
stand behind it, and whether their released pairs agree:

```python
from lsms_library.cluster_agreement import cluster_coordinate_agreement

n = cluster_coordinate_agreement('Ethiopia')   # index (t, v)
n[n.distinct_pairs > 1]                        # clusters whose households disagree
n[n.households > 1]                            # a cluster of one cannot disagree
```

The columns are `households`, `households_with_pair` and `distinct_pairs`. No
coordinate is returned. The pairs are offset for confidentiality, so a
disagreement is not evidence of a move or of an error.

It answers only for waves whose pairs were checked against the raw files:
Ethiopia and Nigeria (every wave), Malawi 2010-11 (`waves=['2010-11']`) and
Niger 2021-22 (`waves=['2021-22']`). Elsewhere the library may have blanked a
household's pair, joined one point to the whole cluster or carried it from
another wave, and a count would show agreement that the raw files do not. Any
other wave raises `ValueError`, which gives the reason and lists the waves of
that country that can be counted.

## Panel IDs

Use the `panel_ids` and `updated_ids` properties to inspect the available
ID mappings.

```python
# Computed lazily on first access
uga.panel_ids      # dict mapping waves to ID tables
uga.updated_ids    # dict of {old_id: new_id} per wave
```

To eagerly preload panel IDs at construction time:

```python
uga = ll.Country('Uganda', preload_panel_ids=True)
```

## How ID Harmonization Works

Different surveys handle panel IDs differently:

- **Stable IDs** -- the same household keeps the same ID across waves
- **Backward links** -- each wave provides a mapping to the previous wave's ID
- **Composite IDs** -- IDs are constructed from multiple survey fields

The library applies each round's `updated_ids` mapping once. For example,
if `A` maps to `B` and `B` maps to `C` in the same round, the returned
ID for `A` is `B`. Applying the mapping again could link `A` to a
different household. Use the returned IDs directly when counting
overlap. Check the country notes for the rounds and samples covered
by a crosswalk.

Some links follow the people and not the household number. In Togo,
2021-22 household 48-8 has the ID `48011`, because its members are those of
2018's household 48-11. The country notes name each such household. Households
linked against the survey's own panel flag have no `panel_weight`.
