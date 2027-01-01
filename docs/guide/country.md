# Working with a Country

The [`Country`][lsms_library.Country] class is the primary entry point. It
provides access to all survey waves, standardized tables, and panel data for a
single country.

## Basic Usage

```python
import lsms_library as ll

uga = ll.Country('Uganda')
```

### Discovery

```python
# Available survey waves
uga.waves
# ['2005-06', '2009-10', '2010-11', '2011-12', '2013-14', '2015-16', '2018-19', '2019-20']

# Available standardized tables
uga.data_scheme
# ['people_last7days', 'cluster_features', 'shocks', 'food_acquired', ...]
```

### Loading Tables

Almost every entry in `data_scheme` is callable as a method:

```python
food_exp = uga.food_expenditures()
roster   = uga.household_roster()
shocks   = uga.shocks()
```

!!! warning "Two entries are properties, not methods"

    `panel_ids` and `updated_ids` appear in `data_scheme` but are
    `@property` attributes returning `dict`, not callables. `c.panel_ids()`
    raises `TypeError: 'dict' object is not callable` -- use `c.panel_ids`.

Each returns a pandas DataFrame with a meaningful MultiIndex.

### Filtering by Wave

Pass `waves=` to load a subset of survey rounds:

```python
recent = uga.food_expenditures(waves=['2018-19', '2019-20'])
```

In a kilogram mode (`food_quantities()`, `food_prices()`, and `food_prices(units='kgprice')`) `waves=` selects what is served, not what the kg factors are estimated from: they read every wave, so the result is the all-waves result restricted to those waves. That read costs what an all-waves read costs, and on a cold cache it builds every wave of `food_acquired`.

The same holds for the cluster identity `v` on household tables. `v` is joined from the country's `sample()` for **every** wave, whatever `waves=` names. So on a cold cache, a request such as `Country('Nigeria').food_coping(waves=['2011Q1'])` builds every wave's `sample` and needs every wave's cover-page sources. If one of those sources is unavailable, the request fails, even though the requested wave is complete. This was kept as the design on 2026-12-01 (GH #1897).

A survey round can lack a column its country table **requires**. When a
successful read returns rows, that column is served with its declared type
and missing values. For example, `Country('Albania').sample(waves=['2004'])`
includes an empty `strata` column, just like the 2004 rows in the pooled
table. A `NullReadWarning` identifies it. With `LSMS_READ_STRICT=1` this
raises `NullReadError`. `Feature` keeps these required columns even if
every selected value is missing.

Partial coverage works differently. In Panama 1997, `sample()` keeps
all 4,945 covers. The 4,938 with a household expansion factor have both
weights and the other seven have neither. This passes strict reads.

An explicit `assets(labels='Aggregate')` request sums only the supplied
`Value` measure. A nonempty result missing that required column still
raises `KeyError`. If the column is present but a group has no reported
values, its total stays missing.

Strict reads also check the tables a calculation uses. For example,
valuing food at median prices can reveal a missing field in a cluster
table. An error in a related table, such as the all-wave `sample()`
that supplies `v`, can surface first.

With `LSMS_READ_STRICT=1`,
`ll.Country("CotedIvoire").cluster_features(waves=["1985-86"])`
returns 100 clusters with both coordinate columns blank. The four
1985–89 CILSS rounds asked for addresses and cluster identifiers.
The reviewed instruments contain no coordinate question.
`ll.Country("Uganda").cluster_features(waves=["2019-20"])`
returns both coordinate columns with missing values. The questionnaire
asked for coordinates and the release omitted them. Malawi's 2024–25
cross-section has the same documented gap. Its 2004–05 forms omitted
the question.

For a script to omit a required column, its country must list the affected
rounds and the reason in `_/absent_columns.yml`. An unlisted omission
still fails the script schema check. A listed column that gains values
keeps them and triggers `AbsentColumnArrivedWarning`. A failed build or
missing wave output cannot be repaired by listing columns here.

Niger's 2011–12 and 2014–15 forms did not ask about soil fertility.
The plot table keeps the empty `SoilFertility` column in its usual
position, including when you request only these rounds. The 2014–15
release also omitted the cluster coordinates. In `_/absent_columns.yml`,
`status` and `evidence` document these exceptions to the all-missing
check. Strict reads still check the later waves, and the library warns
if values appear where an exception is recorded.

This leaves **optional** columns alone. A read confined to a wave that
never supplied one can omit it. A pooled script cache without a record of
the wave's columns, or a read with `assume_cache_fresh=True`, can still
include an empty optional column supplied by a different wave.

### Adding a Market Index

For demand estimation, `market='Region'` adds an index level `m`.

```python
food = uga.food_expenditures(market='Region')
```

On a household table, the library uses the household's `sample.Region`
first. If that label is missing, it looks up `cluster_features.Region`
for the same wave and cluster. A cluster table uses the cluster label
directly. For interview residence, check the household’s recorded
location where the survey provides it.

The meaning of `Region` can change within a country. In Côte d’Ivoire,
`sample(market="Region")` uses five urban and rural domains in 1985–89
and 33 administrative areas in 2018–19 and 2021–22. See
[Reading Region and District by wave](feature.md#reading-region-and-district-by-wave)
for the source fields, grouping examples and the case where a cluster
label differs from a household’s answer.

`market='District'` uses the district label alone, without its region.
Three surveys used to have their own name for this level: Azerbaijan
(`Rayon`), Liberia (`County`) and EthiopiaRHS (`Woreda`). The columns are now
called `District`. `market='Rayon'`, `'County'` and `'Woreda'` still work for
those surveys and give a `DeprecationWarning`. They will be removed in 0.23.0.

### Which asset ages need review?

The surveys ask for years of possession or the age of the item. Some
answers resemble a calendar year. Others are much larger. To inspect the
reports alongside the quantities and amounts, use the optional check on
an item-level table.

```python
import lsms_library as ll
from lsms_library.diagnostics import suspect_asset_ages

items = ll.Country("Malawi").assets()
review = suspect_asset_ages(items, country="Malawi")

pooled = ll.Feature("assets")(["Malawi", "Niger", "Togo"])
review = suspect_asset_ages(pooled)
counts = review.groupby(["country", "t", "AgeFlag"], observed=True).size()
```

For items with positive quantity, `AgeFlag` separates `possible_calendar_year`
(1900 through 2024) from `above_2024`. Only the four rounds below have been
reviewed. An empty result for another round says nothing about its ages.
The check preserves every selected row, including repeated item keys.
It leaves the source table and ordinary reads unchanged.

| Survey | Possible calendar year | Above 2024 |
|---|---:|---:|
| Malawi 2019–20 | 0 | 1 |
| Malawi 2024–25 | 2 | 18 |
| Niger 2018–19 | 1 | 0 |
| Togo 2021–22 | 1 | 0 |

Four of the six flagged Malawi panel entries in 2024–25 also appear in the
cross-section and count once. The reports do not establish the acquisition
year. Subtracting these numbers from the interview year would assume a
meaning that the forms cannot confirm.

Malawi's resale and purchase fields have a separate missing-value rule
([#2161](https://github.com/ligon/LSMS_Library/issues/2161)). The reader
treats 40 resale amounts of 999,999 in 2004–05 and 2010–11 as inferred
missing, along with five purchases of 999,999 or 9,999,999 in 2010–11.
The same rule covers one purchase of 9,999 in 2016–17 and three resale
amounts of 9,999 in 2019–20. The early fields can store
larger values. The survey documentation does not establish a ceiling or
a code for nonresponse in these fields. To examine the original answers,
use the [native survey files](#native-survey-files).

## Accessing a Single Wave

Use bracket notation to get a [`Wave`][lsms_library.Wave] object:

```python
wave = uga['2019-20']
wave.data_scheme   # tables available for this wave
df = wave.household_roster()
```

### Native survey files

Use `wave.sources` when a replication script names an original file or
variable. These operations are separate from the harmonized table methods.

```python
wave.sources.uses(file='GSEC1.DTA', variable='REGION')
wave.sources.files()
native = wave.sources.read('Data/HH/gsec1.dta', columns=['REGION'])
```

For a worked example with a shared wave folder, see the
[Tanzania agriculture guide](https://github.com/ligon/LSMS_Library/tree/development/examples/tanzania_nps).
It selects the original 2008–15 NPS questionnaires by path and checksum,
compares household keys with the Uniform Panel Dataset and keeps the 2014–15
Refresh and Extended samples separate.

The Uganda 2019-20 lookup above finds both `sample` and `cluster_features`.
Lookup preserves the recorded names and reports the requested Wave as
`source_wave`, the logical consumer as `feature_wave`, and the feature,
mapped output and declaration role. Where multiple visits share a folder,
the source label does not certify the file's collection round. Lookup
consults configuration only. A missing result means there is no matching
declaration, not that a file or variable is absent or unused by a Python
or Make builder.

`files()` lists tracked holdings and their recorded DVC checksums, including
unwired files and nested paths. Both `files()` and `read()` require a sidecar
matching the Git index or a SHA-256 entry in the installed wheel's `RECORD`.
The sidecar must name the requested file as its sole output. A plain export
without either authority is not supported for discovery or reads. The
configuration-only `uses()` does not require either. This API searches the
wave's `Data/` tree only, not sibling roots such as Togo 2018's `Data1/`.
A bare filename matches at any depth without regard to case.
If several files share the basename, use the path from the
listing, such as `Data/file.dta` for the root file or
`Data/Panel/Household/file.dta` for a nested one. A read reports ambiguity
rather than choosing a file. Column selection also accepts a unique
case-insensitive match and returns the columns under their original names.
`columns=` selects output from the decoded frame. It does not limit the
data fetched or loaded into memory.

`read()` uses the library's ordinary data decoder for tracked tabular files,
including `.DAT` files with or without companion dictionaries. A DAT
companion must have its own verified sidecar. A local untracked dictionary
or a symlink is refused, even when the primary payload is tracked.
DAT payloads and admitted dictionaries are checked using their recorded
DVC digest convention and staged privately for decoding. This does not
modify the ordinary reader's behavior for its other callers.
The API returns a decoded DataFrame with source names and row order, without feature renaming,
re-keying, or filtering. It requests categorical codes where the decoder
supports that option. It does not export the original file, grant provider
permissions, anonymize records, or certify a producer release. Use a trusted
checkout or installation, not a source tree being edited concurrently.

For byte-verified input to the decoder, record the checksum when preparing a
replication script and supply that value on replay:

```python
file = 'Data/HH/gsec1.dta'
checksum = wave.sources.files().set_index('file').loc[file, 'checksum']
# Save checksum with the replication script, and reuse it on replay.
native = wave.sources.read(file, columns=['region'], checksum=checksum)
```

This mode is available for Stata and CSV only. It checks that the recorded
checksum is still current and that the bytes match it before decoding. It
does not fall back to a similarly named public download. Older DVC checksums
that match only after line-ending normalization cannot verify exact bytes.

## Harmonization Pipeline

When you call a table method, the library applies these transformations
transparently before returning the DataFrame:

1. **Categorical mappings** -- column or index names matching a table in the
   country's `categorical_mapping.org` are mapped automatically.  A table only
   maps when it has a `Preferred Label` column, and it is keyed on the *first*
   column that is neither `Preferred Label` nor a requested label variant --
   so write it `| Original Label | Preferred Label |` (or
   `| Code | Preferred Label |`), raw label or code **first**.  A
   `| Code | Label |` table with no `Preferred Label` is documentation, not a
   mapping, and changes nothing.
2. **Kinship expansion** -- if the wave produces a `Relationship` column, it is
   decomposed into `Generation`, `Distance`, and `Affinity` using the mapping
   in `lsms_library/categorical_mapping/kinship.yml`.  Because step 1 runs
   first, a country `#+name: Relationship` table with `Preferred Label`
   canonicalises the raw survey wording *before* the kinship lookup sees it
   (GH #797; the order was the reverse until then), so one canonical entry in
   `kinship.yml` -- `Spouse` -- can serve `Spouse (Wife/Husband)`,
   `Wife/husband`, and any other wording a wave uses.  The mapping **replaces**
   the raw label in the returned `Relationship` column; the cached parquet
   keeps the raw string, because mappings are a read-path transform (see
   [Caching](caching.md)).
   One consequence of the order: `household_roster(labels={'Relationship': 'X'})`
   feeds the *selected* label variant into the kinship lookup, not the raw
   label -- no country curates a multi-label `Relationship` table today, so
   this has no live instance.
3. **Canonical spellings** -- variant spellings (e.g. `Male` -> `M`,
   `Féminin` -> `F`) are normalized using the rules in `data_info.yml`.
4. **Dtype enforcement** -- columns are cast to declared types. A country's
   `data_scheme.yml` is applied first, then the canonical
   `lsms_library/data_info.yml`, which **wins** on conflict (e.g. `Age: float`
   in Albania's `data_scheme.yml` is overridden to `Int64`).
5. **An exact `(0, 0)` coordinate pair is missing** (GH #1943). Where a row
   carries `Latitude == 0` **and** `Longitude == 0` (in `cluster_features` and
   `plot_features`, in any country), both coordinates are served `NA`. The
   point `(0, 0)` is in the Gulf of Guinea, so no survey location is there. A
   lone zero is kept, because the prime meridian crosses Ghana and the equator
   crosses Uganda. Nothing warns. The withheld rows are counted per wave in
   `df.attrs['coordinates_withheld']` (`{country: {'table', 'columns', 'rows',
   'waves'}}`, kept by `Feature()`) and in
   `lsms_library.coordinates.zero_pair_reports()`. Like the steps above, this
   is a read-path step, so the cached parquet and `Country[wave].<table>()`
   keep the released pair. Malawi 2019-20 is the only live instance: 9 IHS5
   enumeration areas.

!!! note "Where several source rows share one key, one observed row is served"
    Some tables are built from finer rows than their index. `cluster_features`
    is read household by household and served one row per cluster `(t, v)`.
    Where those rows disagree, the library serves one observed row: the most
    complete one, with ties broken by the order the rows arrive in (GH #871).
    It reports the loss as a `GrainCollapseWarning`, also available from
    `lsms_library.country.grain_reports()`. It does not vote, average or blank.

    Because of the tie-break, the value served for a contested key can depend
    on row order. Reversing the order changes Tanzania's cluster `Rural` in 76
    of 264 contested clusters (16 of 36 in 2019-20). It changes Ethiopia's EA
    coordinates in 53 of the 183 EAs whose households carry different fixes.
    For a cluster-level classification, compute one from the household rows
    (for example `sample()`'s `Rural`) with a rule you state. See the country's
    `CONTENTS.org` (GH #837).

## Derived Tables

Some tables are computed automatically from others:

| Derived Table                | Source Table       |
|------------------------------|--------------------|
| `food_expenditures`          | `food_acquired`    |
| `food_prices`                | `food_acquired`    |
| `food_quantities`            | `food_acquired`    |
| `household_characteristics`  | `household_roster` |

You call them the same way -- the derivation is transparent.

`household_characteristics` leaves out a member whose age is unknown: that
person is in no age group and not in `log HSize`, so the groups still add up to
the household size. An `UnknownAgeWarning` gives the number by wave, and
`df.attrs['unknown_age_members']` holds it for the waves concerned, also
through `Feature`. Without the key, nobody was left out for want of an age,
unless a warning said that the count could not run. A member with an age and no
sex is also left out, and is not counted here: 1,302 people in 8 countries, 1,264
of them in EthiopiaRHS. To set aside the households with a member of unknown age:

```python
from lsms_library.unknown_age_audit import unknown_age_reports
hc = ll.Country('Nigeria').household_characteristics()
incomplete = {(h['t'], h['i']) for r in unknown_age_reports('Nigeria')
              for h in r['households']}
```

Some of these people may have left the household, because many surveys do not ask
a leaver's age; the report cannot tell which. The table itself is the same with and without the report.
`LSMS_AGE_STRICT=1` turns the warning into an `UnknownAgeError`, also when the count could not run.

The review covers both EHCVM rounds in Benin, Burkina Faso,
Côte d’Ivoire, Guinea-Bissau, Mali, Niger, Senegal and Togo.
Togo calls its first round `2018`. The other seven use `2018-19`.
All eight use `2021-22` for the second round. In those waves,
`food_expenditures(basis='total')` keeps the available values and reports
coverage only if recorded own production or gifts still lack a value after
any requested valuation. With no remaining gap, the
`food_expenditure_coverage` attribute and its warning are absent. The same
rule applies to `Feature('food_expenditures')`.
See [total-basis coverage](data-methods.md#food_expenditures) for the report
and its scope.

These are derived **tables**, computed at read time from a source table. That
is a different thing from a derived **value**: a number inside a table that the
library constructed from raw survey answers rather than reading off one. Those
are labelled on the row, in a `Derivation` column carrying the key of the
construction -- see the [Derived Values guide](derivations.md). A derived table
does not relabel the rows it inherits; it carries only the
`df.attrs['derivations']` summary, pointing at the table where the derivation
was made.

### Units recorded only as “other”

When two households give the unit as `Autre`, one may mean a bucket and
the other a bunch. That answer alone gives no common size. The same rule
applies to other catch-all labels such as `Other (Specify)` and `Others specify`.
Sizes of named units such as `Tas (Autre taille)` and `Sack (unspecified)`
keep their usual treatment.

- The library keeps a usable weight reported for the row or published for
  the unit. It does not infer a weight for a catch-all unit from other
  households or from prices.
- Without a weight, `food_quantities()` keeps the original unit and
  `food_prices()` omits the price per kilogram. Prices in the original
  unit remain available with `food_prices(units='unitvalue')`.
  `harvest_kg()` and `yield_kg()` omit the unweighed harvest.
- `food_expenditures(basis='total', valuation='median_price')` and
  `food_expenditures(valuation='purchase_gap_median')` skip these rows
  as both donors and recipients. Recorded payments stay in place.
  `valuation='own_price'` can still use the household’s own eligible
  purchases with `basis='total'`.

Read the counts by wave and unit in `kg_factor_catch_all`. `rows_matched`
counts rows in catch-all units and `rows_refused` counts those that would
otherwise have received an average and now lack a weight.

```python
q = ll.Country('Mali').food_quantities()
q.attrs['kg_factor_catch_all']['by_wave']['2014-15']
```

The `valuation_sources` attribute counts purchases and potential recipients
skipped by the median rules under `purchases_unit_catch_all`,
`candidates_unit_catch_all` and `purchase_gaps_unit_catch_all`.
`lsms_library.transformations.catch_all_units('Mali')` lists the labels for Mali.

Some surveys use numbers with a meaning specific to one round. EthiopiaRHS
keeps food unit codes `31` and `95` in the original data. The rule for
“other” applies to `31` in 1994a, 1994b and 1995, and to `95` in 1994b,
1995 and 1997. The interpretation of `95` in 1994b and 1995 is inferred
from the survey team's recode and the 1997 labels. Preserve the country
and wave when working with these data. The 1989 form has its own codes.

### Ethiopia’s household fields and crops

In 2021–22 the household questionnaire asks about crop production over
12 months. Its field numbers have no crosswalk to the holder survey.
Use `household_crop_production()` for these reports. Two fields have
two crop lines each. Keep all 1,096 lines for production and count each
field once for area after checking that repeated measurements agree.

```python
et = ll.Country('Ethiopia')
crops = et.household_crop_production()
area = crops[['ReportedArea', 'AreaUnitCode', 'AreaUnit', 'AreaUnitOther', 'Area']]
fields = area.groupby(level=['t', 'i', 'field_id'])
assert fields.nunique(dropna=False).eq(1).all(axis=None)
field_area = fields.first()
assert len(field_area) == 1094 and field_area['Area'].count() == 181
```

`Area` gives whole-field hectares. Three written units identify square
metres. Pass their `Derivation` key to `et.derivation_inputs(key)` for
all 25 area write-ins. Other local areas have no verified conversion.
The production question has no written unit field.

`Quantity_kg` multiplies `Quantity` by `KgPerUnit`. The `KgSource`
value `metric` identifies kilograms and quintals. `national-extension`
applies the published national harvest factor to a household report.
`national-extension-inferred-size` also interprets unit 113 as large.
These are estimates. The holder table’s `KgFactor` is a survey answer.
Of 42 production zeros, 27 have no supported scale and stay blank in kg.

Four fields above 50 ha account for 87.76% of known hectares. In a
separate set of households, four amounts above 10,000 kg account for
33.98% of converted production. Both totals retain these observations.

### How complete is a food bill?

A household may have paid for rice and also reported a quantity of fish
with no payment amount. Its bill includes the rice. To count such partial
bills, read the purchase disclosure on the result, before any further
pandas operations.

```python
import lsms_library as ll

bills = ll.Feature("food_expenditures")(["Niger"])
wave = bills.attrs["food_purchase_coverage"]["Niger"]["2018-19"]
purchases = wave["roles"]["purchased"]
buyers = purchases["households_with_payment"]
partial = purchases["households_with_payment_and_gap"]
print(partial, buyers, partial / buyers if buyers else None)
```

Counts use households visible in the acquisitions. A gap is a positive
quantity paired with a blank or zero payment. The two amounts have
separate counts. A money-only row can still contribute to spending.
Use the sample table to check for households missing from the acquisitions.

**What can a gap mean?** In the 2018–19 and 2021–22 EHCVM surveys
in Burkina Faso, Mali and Niger, the library values purchased food
consumed over seven days using the unit price of the last purchase.
A respondent may report that transaction in full but use a different
package size for consumption. Of 31,532 partial bills across these six
rounds, 21,770 include at least one such unit or size difference.

The counts refer to `food_acquired`. A survey reader can already have
combined two food codes into one acquisition. When only one of the
two quantities has a value, the combined record can appear complete.
Trace the source lines before using the ratio of the combined amount
and quantity to validate a price.

**Which amounts are independent observations?** The counts describe the
amounts supplied by `food_acquired`. Some were estimated earlier. In
Niger 2018–19, 9,355 of the 63,911 positive purchase amounts already use
other households’ prices. They contribute XOF 7,175,167 of XOF 46,636,756.
An earlier valuation attempt can also leave a blank. Check both the
amount and its recorded derivation.

```python
food = ll.Country("Niger").food_acquired(waves=["2018-19"])
attempt = food["Derivation"].astype("string").str.contains(
    "flagged-purchase-local-median", regex=False, na=False
)
valued = attempt & food["Expenditure"].gt(0)
print(attempt.sum(), valued.sum(), food.loc[valued, "Expenditure"].sum())
```

This distinction carries through to `valuation="own_price"`. The lookup
uses only the household’s own rows. Since 2026-12-20 (GH #2084, ruling
Q-2084 (b)) it skips a purchase whose recorded derivation marks an amount
estimated from other households, a suspect lot or a withheld value, so the
9,355 Niger amounts above no longer price the household’s own produce. In
Niger 2018–19 that leaves unvalued the 64 acquisitions only such a purchase
priced. It also skips a purchase whose quantity the implausible-quantity
check flags (ruling Q-2084, the full donor rule), as the purchase-gap step
below does. An estimate the survey reader did not record as one can still
pass through.

```python
bills = ll.Country("Niger").food_expenditures(basis="total", valuation="median_price")
donors = bills.attrs["valuation_prior_donors"]
print(donors["withheld_rows"], donors["withheld_by_key"])
print(donors["median_price"])  # rows valued; those priced from a group that lost a purchase
```

A quantity flagged as implausibly high or low also prevents
`own_price` and `median_price` from assigning a value to an acquisition
such as a gift or a household’s own produce. The quantity remains
available in `food_acquired()`. To see how much was left out, check the
number of flagged reports and the amount that the first eligible
valuation method would have assigned.

```python
bills = ll.Country("Tanzania").food_expenditures(basis="total", valuation="median_price")
counts = bills.attrs["valuation_sources"]
print(counts["candidates_quantity_implausibly_high"],
      counts["candidates_quantity_implausibly_low"])
held = bills.attrs["valuation_withheld_candidates"]["quantity_implausibly_high"]
print(held["rows"], held["amount"], held["by_source"])
```

In Tanzania, this flags 30 high and 52 low quantities. Together they
would have added about TZS 162.9 million at the screened median prices.
Compare the number of reports with the amount before drawing conclusions
from the spending totals.

On a `Feature` result, `valuation_sources`,
`valuation_withheld_candidates` and `valuation_prior_donors` are keyed
by country, even when you select a single survey. Each entry contains
that country’s own counts.

```python
pooled = ll.Feature("food_expenditures")(["Guatemala", "Tanzania"],
                                         basis="total", valuation="median_price")
print(pooled.attrs["valuation_sources"]["Guatemala"]["candidates_quantity_implausibly_low"])
```

Each country's record is the one `Country(...)` reports, so its `amount`s
are in that country's own currency, also under `numeraire=`, which
converts the frame's columns and not its `attrs`.

### Filling purchase gaps (opt-in)

`valuation="purchase_gap_median"` fills a gap: a purchase with a positive
quantity and an identified unit but a blank or zero amount. The price is
the median unit price that at least three other households paid for the
same food, in the same unit and wave. The rung tries the household’s
cluster first, then its district and region where `cluster_features`
records them, then the whole country. A district is matched together with
its region, because a district code can repeat across regions (Ethiopia’s
do). Each step needs three other households. A gap that no step can price
stays blank. The rung works with either `basis`.

Above the cluster, a step pools the survey’s passes and, in Burkina Faso
2021–22, its panel and cross-section. In the six EHCVM rounds with two
passes (Burkina Faso, Mali and Niger, 2018–19 and 2021–22), 63.9% of the
fills use prices from both; in Burkina Faso 2021–22,
75% mix panel and cross-section. Before the rung was built, pooling the
passes was measured to cost 0.9 points of accuracy and to complete 2,160
more bills. If the country declares no `cluster_features`, or a source
file it needs is not held, the rung warns and uses the cluster and national
steps only. Any other failure to build `cluster_features` raises (GH #2157),
including a source that cannot be fetched (offline, for instance) and a
failing script behind a table built by one.

```python
niger = ll.Country("Niger")
bills = niger.food_expenditures(valuation="purchase_gap_median")
fills = bills.filter(like="Filled_")
print(fills.sum())

# Drop the national fills, the least accurate step:
local = bills["Expenditure"] - bills["Filled_national"]

# The amounts as reported, without any fill (to float rounding, about
# 1e-10 under period="year" on a row that exists only through a fill):
reported = bills["Expenditure"] - fills.sum(axis=1)
```

Each `Filled_` column holds the part of a row’s `Expenditure` filled at
that step, and 0 elsewhere. The columns are rescaled by `period=`, summed
by `labels=` and converted by `numeraire=`, like `Expenditure`. A call
without the rung has no such column. `bills.attrs["valuation_purchase_gaps"]`
counts the rows and amounts filled at each step. Each wave’s purchase
coverage gains an `after_valuation` block:

```python
wave = bills.attrs["food_purchase_coverage"]["Niger"]["2018-19"]
after = wave["roles"]["purchased"]["after_valuation"]
print(after["filled"], after["households_completed"], after["remaining_gaps"])
```

Only amounts the household itself reported serve as prices. Amounts
estimated from other households, such as Niger 2018–19’s
`flagged-purchase-local-median` rows, do not, and filled amounts never
do. The rung can fill the Niger purchases an earlier valuation left
blank; `valuation_purchase_gaps["filled_by_key"]` counts the fills by the
derivation keys the rows carry.

In a `Feature()` result, a country whose ladder lacks a step (Mali has no
district) carries NA in that step’s column.

Accuracy is measured only on the EHCVM rounds of Burkina Faso, Mali and
Niger. There, the rung was run on the served purchases with a fifth of
the households held out at a time. About 76% of the cluster prices it
gave a held-out purchase fall within ×1.25 of that purchase’s own price,
as do 64% of district, 58% of region and 45% of national ones. In the
2018–19 and 2021–22 rounds of
these three countries, the rung fills 112,261 of 117,028 gaps and
completes 27,842 of the 31,532 partial bills; 14,910 of the fills come
from the national step. The rung runs on other countries too, with
unknown accuracy.

The rung prices the quantity as reported, so a misrecorded quantity
would become a wrong filled amount. A gap whose quantity Site Q flags is
therefore left blank and counted. Site Q flags a quantity more than 100
times the 90th percentile of the positive quantities in its food, unit
and wave (or in a coarser cell of the same wave where that one is too
small), and one below a hundredth of their 10th percentile. A purchase
whose quantity Site Q flags does not serve as a price either, since its
price per unit is wrong by the same factor. Uganda 2019–20 records a gap
of 10,000 kg of pork, which would otherwise be filled at UGX 100 million:

```python
uganda = ll.Country("Uganda")
bills = uganda.food_expenditures(valuation="purchase_gap_median")
counts = bills.attrs["valuation_sources"]
print(counts["purchase_gaps_quantity_implausibly_high"],
      counts["purchase_gaps_quantity_implausibly_low"])
held = bills.attrs["valuation_purchase_gaps"]["quantity_implausibly_high"]
print(held["rows"], held["amount"])  # the amount the rung would have filled
print(bills.attrs["valuation_purchase_gaps"]["donors_excluded_implausible_quantity"])
```

In a `Feature()` result, each wave’s `after_valuation` block carries the
same counts as `withheld_quantity_implausibly_high` and
`withheld_quantity_implausibly_low`, and `withheld_unit_catch_all` counts the gaps in
a unit recorded only as "other", which the rung skips. A quantity just inside Site Q’s
thresholds is still priced as reported, so check the largest fills before
relying on a total:

```python
from lsms_library._food_expenditure_coverage import PURCHASE_GAP_KEY

fills = niger.derivation_inputs(PURCHASE_GAP_KEY)
fills = fills[fills["country"] == "Niger"]
print(fills.nlargest(10, "Expenditure")[["t", "i", "j", "u", "Quantity", "Expenditure"]])
```

`derivation_inputs` lists the rows filled by the calls made earlier in
the same Python session, for every country, so filter on `country`.

### Which payments and inferred prices matter most?

Use one country at a time and the original acquisition units. The checks
below preserve reported amounts and leave the valuation defaults in place.

```python
from lsms_library.food_audit import purchase_influence, valuation_support

country = ll.Country("Nigeria")
screen = purchase_influence(country, waves=["2018Q3"])
print(screen.by_wave)
print(screen.by_food.nlargest(5, "flagged_share_of_wave"))

support = valuation_support(country, waves=["2011Q1"], national_minima=(1, 5, 10))
print(support.by_support)
print(support.sensitivity)
```

The purchase screen looks for a payment, quantity or implied unit value
at least 100 times its corresponding median among at least 20 matched
pairs, including the purchase itself. The comparison matches food,
wave and native unit, and uses the currency, period, recall days, visit
and package size when recorded separately. Adjust `multiple` and `min_pairs` to
check sensitivity. A purchase counts once even if it exceeds several
thresholds. Insufficient evidence leaves the flag missing. Always check
the unassessed count and the share of money assessed.

The support check follows the optional median valuation. Each national
minimum withholds estimates backed by fewer prices at the **national**
step. Compare `total` with `unvalued`, the number of nonpurchase
acquisitions still lacking a value. A smaller total can reflect fewer
priced acquisitions. The `rows` results of both checks
are for private inspection. In `support.rows`, compare `donor_prices` with
`donor_households` and `donor_clusters` because several prices can come
from one household or cluster. These counts describe the current
valuation step. A donor price is one eligible purchase amount divided by
its quantity. The median step excludes purchases whose recorded
derivation identifies a previous estimate, and purchases with a quantity
flagged as implausible.

In Niger 2018–19, 9,355 purchases carried estimates from other households.
Before screening, 5,195 of 17,468 median valuations drew on a group
containing such an estimate. For 41, every donor amount was an estimate.
Four acquisitions relied on 54 households in one district that repeated
a single regional price based on seven reports from four other districts.

After screening, 17,464 acquisitions received median valuations.
Of these, 5,191 used groups that lost at least one donor. The four
acquisitions now draw on a national group of 214 prices. Across **all**
Niger rounds, the quantity screen excludes a further 203 purchases.
None of these additional exclusions is in 2018–19. Separately, the
quantity screen leaves eight nonpurchase reports unpriced in 2011–12
and 2014–15.

In `support.rows`, `donor_prior_assignments` counts both kinds of excluded
purchases in the group selected for a row. Check
`attrs["valuation_prior_donors"]` on the valued bills for counts by method.
A high donor count can give a misleading impression of local coverage
or precision.

A cluster can identify the original sampling area even after households
move. In Malawi’s 2024–25 retained panel, 201 of 1,693 cluster valuations
have no purchase donor in the recipient’s current district (GH #2085).
Those valuations cover 123 households.
For local price comparisons, check what `v` measures in that survey.
Pass current labels to count this directly:

```python
w = ["2024-25"]
malawi = ll.Country("Malawi")
current = malawi.sample(waves=w)[["District", "Region"]]
support = valuation_support(malawi, waves=w, current=current)
print(support.by_current_area)
```

For each imputed acquisition, `donor_households_same_District` counts
donor households that report the recipient’s current district, and
`donor_households_unknown_District` counts donors with no usable label.
`current_District_support` is `same`, `elsewhere` or `unknown`. Every
non-key column of `current=` is treated as an area, so select only the
area columns (a `country` index level or column on `current=` is sliced
to the food input's country and dropped). A
district is compared within its region. Missing, blank or conflicting
labels count as unknown. The labels say where the cover places a
household, which is not always where it lives now: Malawi’s 2016–17
panel cover records the baseline district. A city and its surrounding
district are separate labels. The labels never say where a purchase took
place. A donor can be the recipient’s own household.
Neither the ladder nor any value changes.

### EHCVM last purchases before harmonization

The EHCVM purchase value multiplies the seven-day purchased quantity by
the last bill over the last count, and only where the last purchase is in
the consumption's own unit and size labels. Two checks read the raw
section 7B answers and the survey's unit-weight table. The section 7B
check reads each file twice, in its codes and with its labels after the
wave's own spelling fixes, so `valued_876` marks the lines that rule
values. Neither check changes a value; each flag is missing where its
comparison cannot be made.

```python
from lsms_library.food_audit import ehcvm_unit_weight_spread, last_purchase_screen

screen = last_purchase_screen("Burkina_Faso", waves=["2021-22"])
print(screen.summary)        # one row per flag, file (panel, cross-section) and wave:
                             # lines judged, lines flagged, and how many the rule values

cells = ehcvm_unit_weight_spread("Burkina_Faso")
print(cells[cells.several_scales])
```

`count_equals_marking` marks a count equal to the number printed on the
last unit, such as 25 `Sac (25 Kg)`. Beside it are the bill per unit of
measure read both ways and the median price of other households in the
cluster. `package_dimension` says whether the label states a mass or a
volume, and the measures are in kilograms or litres to match
(`Bouteille de 5L` is 5 litres).
`low_unit_value` marks a bill of at most XOF 1 per unit, and
`high_unit_value` one at least ten times the median of its product and
package. `cut_switch` marks bone-in meat units against boneless ones.
In the unit-weight table, `several_scales` marks a cell whose weighings
differ at least tenfold, and `served_kg` gives the weight the library
serves. A summary count of 0 means nothing was found only where
`judged` is positive. Each count is a lead to check against the
questionnaire, not a finding of error.

## Implausible quantities and prices

Reading a table can warn that some of its quantities, areas, hours or prices are
implausible (`QuantityImplausibleWarning` and its subclasses). The rows are
served unchanged. The message gives the country, wave, table, field and number
of rows, and no example rows, which keeps a job's log short and readable. The
rows themselves are one call away:

```python
from lsms_library.quantity_audit import quantity_reports
crops = ll.Country('Nigeria').crop_production()
rows = [o for r in quantity_reports('Nigeria', 'crop_production') for o in r['offenders']]
```

Uganda's `plantings` has one more finding, `UnevenPlotAreaWarning`: plots whose crops are
recorded with different plot areas, although the area belongs to the whole plot. The guide to
[plantings](plantings.md#checks) explains it.

The reports end with the process, so a batch job must read them before it exits.
Some tables are built by a script that `make` runs in a child process. A finding
made there is printed on standard error, but its rows are not in your session's
`quantity_reports()`. To see example rows, set `LSMS_QUANTITY_DETAIL=1` before
the build. A later read takes the stored table and does not run the script again,
so it prints nothing for a finding made there.

| Variable | Effect of `1`, `true` or `yes` |
|---|---|
| `LSMS_QUANTITY_DETAIL` | The messages also print up to a dozen example rows, with household ids and amounts. |
| `LSMS_QUANTITY_STRICT` | The first finding raises `QuantityImplausibleError`. Its text follows the same rule. |

## Supported Countries

Countries are organized under `lsms_library/countries/` (or the tree named by
`LSMS_COUNTRIES_ROOT`). To see what's available:

```python
ll.countries()                          # every registered country
ll.countries(feature='food_acquired')   # those that declare a table
```

Listing the directories yourself is **not** the same thing: the tree also
holds staged microdata that nobody has wired up yet (`Bulgaria`, `Nicaragua`,
...), which `ll.countries()` omits and `ll.Country()` refuses.

### Which names are accepted

`ll.Country(name)` accepts **exactly** the names in `ll.countries()`: a
directory directly under the config root that carries a `_/data_scheme.yml`
(GH #915). Everything else raises a `ValueError`, before any data is read:

| `name` | raises |
|---|---|
| a registered country, e.g. `'Uganda'` | nothing |
| no such directory, e.g. `'Ghana'` (a typo, or a wrong case like `'uganda'`) | `ValueError: No such country 'Ghana'. Did you mean 'GhanaSPS' or 'GhanaLSS' ...?` |
| not a single non-hidden directory entry: `''`, `'./Uganda'`, `'Uganda/'`, `'Uganda/_'`, `'Uganda/2019-20'`, `'.dvc'`, a `Path` | `ValueError: No such country ...` |
| a directory without `_/data_scheme.yml`, e.g. `'Bulgaria'` | `UnregisteredCountryError` (from `lsms_library.errors`, a `ValueError` subclass) |
| a path out of the root, e.g. `'../..'` | `ValueError: ... path traversal not allowed` |

A non-string name that cannot be joined to a path (`5`, `None`, `b'Uganda'`)
still raises `TypeError`.

**The opt-in, for acquisition and scaffold code only.** Code that works on a
country directory *being built*, before its `_/data_scheme.yml` exists, passes
`ll.Country(name, allow_unregistered=True)`: wave discovery
(`data_access.discover_waves`), provenance stamping
(`scripts/backfill_wave_provenance.py`) and cache maintenance
(`lsms-library cache clear` / `cache list --country`) do. It relaxes only the
`_/data_scheme.yml` requirement. Such a `Country` declares no tables, and its
`waves` come from the `Documentation/SOURCE.org` scan. Analysis code should
never need it.

On the command line, `lsms-library waves|tables --country <name>` prints the
refusal and exits 1. `lsms-library countries` lists exactly `ll.countries()`.

*An entry symlinked out of the root (GH #1085, ruling (a), 2026-12-21).* An
entry that is a symlink to a directory **outside** the root is neither listed
by `ll.countries()` nor accepted: `Country()` refuses it as path traversal.
Both read one predicate, `catalog._resolves_within`. A symlinked entry whose
target stays inside the root is listed and accepted like its target, and a
relative or symlinked `LSMS_COUNTRIES_ROOT` is fine. Until #1085, such an
entry was listed and then refused.
