# GH #2457, Malawi crop harvest and sale units

**Search tier used** — ripgrep and Git. Standing definitions and cache
rules come from `STANDING.md` §§3–4. This draft covers crop units only.

## §1 Task, restated

Where the Malawi `crop_production` form records code 13 (Other, specify),
recover the weight of the reported unit if the answer states it or the
same wave publishes an exact match. Preserve the original quantities,
payments and sale placement, including the Farm-level rows of GH #1457.
Leave a missing weight missing in every other case.

## §2 Existing machinery

The country functions below are in `lsms_library/countries/Malawi/_/malawi.py`.

|Function or definition|Use in this change|Regression coverage|
|---|---|---|
|`_normalise_unit_text`, `_recover_unit_code` (1530, 1779)|Reuse the GH #856 listed units first, including 2024–25 G and I|GH #1724, #2457|
|`_harvest_block`, `_sale_block`, `_consolidate_harvest` (2035, 2235, 2920)|Extend the native lines and keep the original grouping|GH #1190, #1457 and `test_malawi_sale_basis.py`|
|`crop_conversion_factors`, `with_region` (4297, 4518)|Reuse the crop and state dictionaries. The public factor view discards some file codes and `with_region` uses the country API after the build|GH #2457 exact cells and current-cover cases|
|`union_derivation_key` and the sale basis input readers|Keep prior keys and reuse source selection|GH #2457 inputs and output correspondence|
|`transformations.py` functions `harvest_kg`, `yield_kg`, `sold_kg_factors`|Existing callers of the total and per-unit fields|Paired builds in §5|

## §3 Definitions & conventions in force

- `lsms_library/data_info.yml`, `crop_production`, entries for
  `Quantity_kg`, `Quantity_sold_kg`, `Quantity`, `Quantity_sold` and
  `KgFactor`. Totals belong on their own line. A shared factor for a
  catch-all label would impute kilograms to unrelated containers.
- `Malawi/_/CONTENTS.org`, GH #856, #1457, #2140, #2193 and the
  2026-12-24 entry for GH #2457. The unit and condition of the sale
  can differ from the harvest. A perennial fresh or dry response must
  remain distinct from a shelled or unshelled condition.
- The 2026-12-24 decision gives priority to listed codes, then an
  explicit weight, then a named container in the wave's own file.

## §4 Invariants & assumptions

- A stated weight assumes a count of units. A tonne means 1,000 kg.
  Keep the reviewed spelling lists explicit. A general expression may
  misread vehicle capacity, a line total or two alternative sizes.
  A stated 50 kg bag takes precedence over a crop-specific factor.
- Only 2019–20 publishes the two crop conversion files. Match the
  current household cover separately for the cross-section (1/2/3)
  and panel (100/200/300). Both code the third region as Southern.
  The tables spell that region South. A missing match supplies no
  region. Reject ambiguous covers and duplicate factor keys.
- Every positive contributing line must be weighed or the row receives
  no total. The sale goes on its single existing carrier. Register the
  harvest and sale sources separately. A mixed row can have both keys.
- Four new sidecar prerequisites belong to the 2019–20 crop target in
  `Malawi/_/Makefile`. Renew the three independent plot leaf digests
  and the no-builder digest only after checking their prior contracts.

## §5 Reuse decision and measurements

`crop_unit_text_factors` preserves original file codes such as 31A.
`cover_region` reads the released covers without a recursive Country
build. Using the same three numeric codes for both halves lost seven
panel harvest totals and three sale totals on those rows. A paired
change of the translation alone recovered 311.219 kg and 173.25 kg.
The generic metrology reader accepts volumes and counts beyond the
approved list. Neither prices nor averages supply missing weights.

On development `cfea9c0ae` and the draft, isolated cold builds yielded
197,008 crop rows. Original quantities, payments and sale values agree
exactly. Of the rows still labelled Other, 319 harvests (293 stated,
26 published) and 104 sales (95 stated, 9 published) have weights.
The 2024–25 GH #856 recovery also changes 73 harvest labels and 13
sale labels. Of 40 previously unjudged harvest values, 37 have no
warning and three become `low_per_unit`.

Across all waves, nonmissing `harvest_kg` grows from 123,198 to 123,543
with the same median in every wave. Nonmissing `yield_kg` grows from
71,466 to 71,662. Existing sale factors still derive from the sale unit.
Reclassifying units in 2024–25 changes those factors and the local
median-price valuation. Recorded crop revenue remains MWK 4,931,381,091.
Of 47 requests, 39 agree exactly, two raise the same missing-unit error,
and six differ (crop production, harvest kg, harvest and sale factors,
yield and the local valuation). The other 29 declared tables agree.

## §6 Open questions for the human

A reported count might itself be a weight. One sugar cane sale accounts
for about 94% of the 2019–20 sale kilograms recovered here. The recorded
values are intact. A decision to reinterpret them would require separate
evidence. Farm input units and food units are separate tasks.

### Phase 3 — verification

- OK (§§3–4) — `_unit_text_weights`, `derive_kg_in_unit_text`,
  `derive_kg_of_named_unit`, `_sum_text_kg`, `attach_sold_kg` and
  the wave scripts. Direct checks include overlaps, refused partial
  totals and duplicated sales. The first 55 tests took 99.507 measured
  seconds, rounded to 100 in the shard plan. The expanded 64-case file
  passed on a cold cache in 87.276 measured seconds.
- OK (§§2–4) — The first input readers lost unlabelled cover and factor
  codes. They also removed blank sale fields and failed on an explicit
  2013–14 request. Eight new checks failed on that draft. All pass
  after preserving the numeric cover, file-qualified raw factor cells
  and blank columns. Explicit requests outside the registered waves
  now raise KeyError before any file read. The released-input replay
  checks each of the 26 harvest and nine sale matches against its
  source cell and the corresponding served total. A ninth new test
  checks numeric and labelled synthetic cells. Twenty-one isolated
  deliberate faults failed their tests. Unchanged and comment-only
  controls passed.
- OK (§4) — The executable Make digest changes from `99aeb0df90dc`
  to `9f84dec41495`. With the new prerequisites and old digests the
  protections refuse enrollment. There is still no cluster builder.
  All 24 dry runs agree and all 14 independent plot scripts have
  unchanged hashes and exact cold outputs, including dtypes and attrs.
  GH #1742 and #1831 rejection controls remain in force. Of 3,256
  cache signatures, only Malawi's 30 tables and 180 waves change.
