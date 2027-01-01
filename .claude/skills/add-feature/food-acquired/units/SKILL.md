---
name: food-acquired-units
description: This skill should be used when adding a new wave or country to food_acquired and the unit (`u`) index needs to be clean native labels — decoding numeric/coded units to names, borrowing labels across sibling surveys, and avoiding the gotchas that leak raw codes. It is distinct from kg conversion (covered by the parent food-acquired skill, Step 3) — it is about making `u` itself a clean set of native unit labels before any kg factor is applied.
---

# Decode & clean food_acquired unit labels (`u`)

The `u` index level of `food_acquired` must be a clean set of **native unit
labels** — `Heap`, `Pail (Small)`, `American Tin`, `Bunch`, `kg`, `Value` —
with **no leaked numeric codes** (`19`, `4A`), **no item names** (`Banana`),
and **no case/spelling duplicates** (`PIECE` vs `Piece`). This is a separate
job from converting units to kilograms (parent skill, Step 3): you decode and
clean the *label* first; the kg factor is applied to a clean `u` afterward.

The #223 "Layer 2" effort drove every existing country to this state. When
you add a new wave or country, repeat the checklist below — the same handful
of gotchas recur every time.

## The audit: is `u` clean?

Run this on the built `food_acquired` before you consider the unit work done:

```python
from lsms_library import diagnostics
diagnostics.food_acquired_u_code_leaks('YourCountry')   # codes still in u
```

`food_acquired_u_code_leaks` flags any `u` value matching `^\s*\d` (a leaked
raw code). The regression net is `tests/test_u_code_leak.py` — add the
country there once it is clean (and read its header comment: it is the
running ledger of every country's leak count and which residuals were
*accepted*, see below).

A leak count > 0 means the decode below is incomplete (or silently dead — see
the gotchas).

## Decode toolkit — sources in priority order

When `u` comes through as numeric codes (or coded strings), find the label
from the first source that has it:

1. **The source file's own value labels.** Stata `.dta` / SPSS `.sav` carry
   value labels. Read with `get_dataframe(fn, convert_categoricals=True)` and
   the codes resolve to names for free. *Check this first* — many "code leaks"
   are just `convert_categoricals` not being set, or a CSV export that
   dropped the labels (the `.dta` of the same survey often still has them —
   Nigeria GHS).

   *When the labelled `.dta` is huge, do not read it categorically just to
   decode units.* `convert_categoricals=True` parses every row, which is
   intractable for a pathologically large file — GhanaLSS GLSS7
   `g7sec9b.dta` is a **3.2 GB dense food×household matrix** (a row per food
   per household, mostly empty), and the script read it *twice*. There is a
   small label-stripped variant (`g7sec9b_small.dta`, 284 MB) but it carries
   **no** value labels. Lift the labels **once** via a metadata-only read —
   `pyreadstat.read_dta(fn, metadataonly=True)` returns `(empty_df, meta)`
   with `meta.variable_value_labels` (the `code → label` dicts) and skips the
   data matrix (≈0 s even at 3.2 GB; only the download costs) — bake the map
   into `categorical_mapping.org` (e.g. `#+name: unit_9b`, the #384 GLSS7
   units map), then read the **small** variant for the data and decode its
   numeric unit codes from that org table. The huge file is never read at
   build time again. (GhanaLSS #453 / #384.)

2. **A sibling survey in the same program.** If this survey's `.dta` lost its
   labels but uses a *standardized* coding shared across a survey family,
   borrow the labels from a sibling that kept them. The EHCVM family does
   this: `lsms_library/categorical_mapping/ehcvm_units.org` (`#+name:
   ehcvm_units`) is the union of `s07bq03b` value labels across all 8 EHCVM
   countries, applied via `mappings: ['ehcvm_units','Code','Preferred Label']`
   in `data_info.yml`. Regenerate it with
   `slurm_logs/build_ehcvm_unit_codebook.py` if a new sibling is added.

3. **The questionnaire / codebook.** Survey documentation (Excel `Unites`
   sheets, IHPS "CODES FOR UNIT" PDF pages) lists the code→label map. Fetch it
   with `data_access.get_data_file('{Country}/{wave}/Documentation/foo.pdf')`,
   which returns a local `Path` (lock-free; **never** shell out to `dvc` — see
   `CLAUDE.md` §"Data Access"), then
   read with `pdftotext` or `pd.read_excel`. **Watch the scheme:** the
   questionnaire's generic list may use *different numbering* than the data
   (EHCVM's `Unites` sheet is 1–57; the data codes are 100–700 — they do not
   align, so the questionnaire could not decode the data codes there).

4. **A country-level `units` / `unit_labels.org` table.** Some countries ship
   a hand-curated `Code | Label` table (`{Country}/{wave}/_/categorical_mapping.org`
   `#+name: units`, or GhanaLSS's standalone `_/unit_labels.org`). Apply via
   `get_categorical_mapping` or the country `food_acquired.py`.

**Never fabricate a label.** If no source defines a code, leave it as the code
and *document it as an accepted residual* (see below) — do not guess. Wrong
unit labels silently corrupt downstream prices and kg aggregates.

## Accepted residuals

Some codes are genuinely undecodable from any available source: out-of-range
data-entry codes (Malawi's 19), or item-specific local units whose names no
codebook records (Togo `659/660/662` = banana/meat/yam portions; Burkina
`254/255` = meat portions, size in a separate column). The convention:

- Leave them as codes (do **not** invent a label).
- Document them in `{Country}/_/CONTENTS.org` — what they are, why undecodable.
- Note them in the `tests/test_u_code_leak.py` header ledger as ACCEPTED.

**What the kg ladder does with them (GH #962 — this paragraph used to say
the opposite).** An accepted residual is a *unit we cannot name*, not an
*absent* unit, so `transformations.food_kg_factors` treats it like any other
non-metric label: it enters the price-ratio inference and, where its
`(t, j, u)` cell or its households' u-pooled ratio can be estimated, it
**receives an inferred factor** — usually the u-pooled `unit` rung, since a
residual is rare enough that its own `(item, unit)` cell seldom clears
`min_reports` — and therefore **is included** in
`food_quantities(units='kgs')` (`u='kg'`), `food_prices(units='kgvalue')`
and every per-kg figure. The factor's provenance is disclosed per row in
`KgFactorSource` (and counted in `attrs['kg_factor_sources']`); read it
before trusting a residual's kilograms. Measured on Uganda after #967: the
eight unlabelled codes (`136`, `156087`, `139093`, `142092`, `156096`,
`156090`, `181087`, `142090`) sit on 24 rows, all 24 served by the `unit`
rung. Togo `659/660/662` and Burkina `254/255` are served the same way.

Only the **missing-unit sentinels** are kept out of the inference:
a NaN `u` and the spellings in `transformations._U_SENTINELS`
(`Unknown`, legacy `Manquant`; case/space-insensitive) get
`KgFactorSource == 'none'` unless the survey shipped its own kilograms
(`survey_kg`), and the currency-denominated `Value` gets `none` too. So:

| `u` is… | kg factor | in `units='kgs'`? |
|---|---|---|
| metric / stated size (`Kg`, `Sack (50 kgs)`) | `metric` | yes |
| native or count unit, **or accepted residual code** | `item_unit` / `item_unit_tight` / `item_unit_nonpurchase` / `unit` / `unit_nonpurchase` / `none` | yes, where a rung serves it |
| missing-unit sentinel (NaN, `_U_SENTINELS`) | `none` (or `survey_kg`) | only via `survey_kg` |
| declared in `_/no_kg_factor.yml` (an `(item, unit)` cell) | `none` (or `survey_kg` / `metric`) | only via those |
| `Value` | `none` | no |

**Item-level "no kg factor" (GH #1042).** When an item's own kg-labelled
rows are wrong, every inferred rung for that item divides by a corrupt
`(t, j)` baseline and no gate notices -- GhanaLSS eggs: the egg `Kilogram`
rows price at the per-egg price, so `(Egg, Single)` was 0.50 kg per egg and
`(Egg, Crate)` 0.030 kg. Declare the cells in `countries/{C}/_/no_kg_factor.yml`
(`item`, optional `units` list -- absent means every unit -- and a required
`reason`). Match the country's `j` labels and the `u` labels served by
`Country` after `_finalize_result`. Check the spellings on the returned
frame before declaring an exclusion. `Country._no_kg_factor_cells` reads
the file and the derived food tables pass it to `food_kg_factors(no_kg=...)`.
Inspect `attrs['kg_factor_declared_none']` for `rows_matched` and
`rows_refused` per cell. Use this for a known error in inference and
record the measured factors in `reason`.

Since GH #2089, any edit to this file, including a comment, changes
every L2-country cache hash in that country. Wave hashes stay unchanged.
Uganda's `nutrition` builds from the Country food API and incorporates
the exclusion. A country script that calls `food_quantities_from_acquired`
directly must pass `no_kg=` itself, and `unit_kg=` if the country declares
unit weights in a `u_kg` table. GhanaLSS `nutrition.py` passes both
(GH #1072, #2793; its only declared weight today is the global `Quintal`.
A liquid's gallon states its volume in the `u` label, not in `u_kg`).

**`_U_SENTINELS` is a closed vocabulary.** A *new* spelling of "no unit"
(`'None'`, `'N/A'`, `''`, `'---'`) is NOT recognised: it is treated as a
unit and acquires a pooled price-ratio factor. Write missing units as
`transformations.U_UNKNOWN`; do not invent a spelling.
`tests/test_962_unit_sentinel.py` sweeps the country tree for literal
strings written into `u` via `fillna(...)` and fails on one that is neither
a sentinel nor in its evidence ledger.

Either way these rows still contribute to `food_expenditures`
(unit-independent) and `food_prices(units='unitvalue')` (per-native-unit).
The missing-unit sentinels and `Value` do NOT (GH #1068 / #1129, ruling
@ligon 2026-11-12): `unitvalue` drops both and counts them in
`attrs['price_rows_dropped']` (`unknown`, `currency`), and
`food_quantities(units='units')` drops the sentinels and counts them in
`attrs['quantity_rows_dropped']`. And since GH #1509 the kg price-ratio
inference reads only `s == 'purchased'` rows as evidence; a produced or
in-kind row is still served the factor its `(j, u)` gets from purchases.
The one exception is two separately labelled rungs (amendments, @ligon
2026-11-12): a `(j, u)` cell with NO priced purchase in any wave reads
`item_unit_nonpurchase`, the item estimator run on the non-purchase rows
alone, ABOVE the u-pooled purchase rung `unit` ("Item self-valued first");
then `unit`; then `unit_nonpurchase`, the u-pooled `unit` estimator (pooled
over items, ungated like `unit`) on the same rows; then `none`. A cell with
any purchase never reads either, and its order (`item_unit`,
`item_unit_tight`, `unit`, `none`) is unchanged.
Changing the residual policy (e.g. refusing them a pooled factor) is a
scientific decision with its own before/after accounting, not a doc fix.

## Gotchas that actually bit us

- **Float-stringification (the #1 cause of silent leaks).** A numeric code
  column reaches `myvars` as a float (`1.0`), but dict/table keys are string
  codes (`'1'`), so `.map`/`.replace` misses *every* row. `format_id` is
  auto-applied to `idxvars` but **NOT** to `myvars`. Normalize before lookup:
  `u=('s8hq13', lambda x: unitsd.get(format_id(x), pd.NA))` — the same pattern
  used for the `j` (item) mapping. (GhanaLSS #348.)

- **`get_categorical_mapping(tablename='units')` returns `{}` without a value
  column.** It defaults `idxvars='Code'` but takes the value column from
  `**kwargs`; with none, `df_data_grabber` yields a column-less frame → empty
  dict → the decode is silently dead and *all* codes leak. Pass the value
  column: `get_categorical_mapping(tablename='units', Label='Label')`.
  (GhanaLSS #348.)

- **In-table `#` comments break org tables.** A `#` line *between* `#+name: u`
  and the table, or *inside* the table rows, severs the table from its name
  and `df_from_orgfile` silently returns nothing. Put comments **above**
  `#+name:` or after the whole table — never between or inside.

- **Reserved `u` sentinels.** `kg` and `Value` are reserved
  (`_RESERVED_U_SENTINELS`). A country `#+name:u` table must not remap them
  (e.g. tagging `Kg` so it collides with the `kg` conversion sentinel — #361).
  `food_quantities` / `food_prices` are sentinel-protected; don't fight it.

- **`u` categorical mappings are additive.** `u` is in
  `_ADDITIVE_CATEGORICAL_TABLES`, so a country `#+name:u` table is *row-unioned*
  with the global `categorical_mapping/u.org` (kg-variant → `Kg`) rather than
  replacing it. Add only the country-specific rows; don't re-declare the
  global kg variants.

- **Metric-string magnitude safety.** A "unit" like `10Kgs` is a *quantity in
  kg*, not a unit name. Relabeling it to `Kg` without scaling makes the
  quantity wrong by 10×. *Convert* it: scale `Quantity` by the factor and tag
  `u='kg'` (Malawi `_metric_kg_factor`). The greedy-token guard must reject
  non-metric look-alikes (`10Giraffes` ≠ 0.01). Item-*independent* metric
  magnitudes convert cleanly; item-*dependent* containers (`sachet`, `bottle`)
  need a per-item factor and should stay native if you don't have one.

- **Case / spelling dupes.** Title-case and fold variants (`PIECE`/`Piece`,
  `american tin`/`American Tin`) via a `spellings` inverse dict or a
  `Preferred Label` table, so they collapse to one `u`.

## Worked references

- **`.dta` value labels present** → Nigeria `_/units.py`, `categorical_mapping.org` (#375).
- **Sibling-borrow codebook** → `categorical_mapping/ehcvm_units.org`, Togo/Burkina (#373).
- **Questionnaire decode** → Malawi `2013-14/Documentation/IHPS…PDF`, `_/categorical_mapping.org` `#+name:u` (#383/#399).
- **Country `units` table + float gotcha** → GhanaLSS `1991-92/_/food_acquired.py` (#348).
- **Free-text cleanup + magnitude safety** → Malawi `_/malawi.py` `_clean_freetext_unit` / `_metric_kg_factor` (#382/#391).
