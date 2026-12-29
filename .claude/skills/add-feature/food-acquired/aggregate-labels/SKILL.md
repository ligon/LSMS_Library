---
name: food-acquired-aggregate-labels
description: This skill should be used when calling `labels='Aggregate'` (or any `labels=X`) on food tables and needing to know the API contract — what happens when a country lacks the column, the `LabelUnavailableError` / Feature-degrade behavior, and which food countries curate an Aggregate column. It covers the caller/contract side and cross-country comparability. For DESIGNING the buckets themselves (the CFE β-spread test, carve-outs, `Aggregate (short)`), see the parent food-acquired skill's "Designing the Aggregate Label" section — this sub-skill does not repeat it.
---

# The `labels='Aggregate'` contract

`labels='Aggregate'` selects the country's curated food names for demand
estimation. Uganda's 175 table rows give 166 Preferred names and 93 groups.
The `Matoke (bunch)`, `Matoke (heap)` and `Matoke (cluster)` entries
all map to `Matoke`. The *design* of those buckets
— when to add them, the CFE β-spread criterion, carve-outs, the `Aggregate
(short)` companion — is owned by the parent skill's **"Designing the `Aggregate
Label` and `Aggregate (short)` columns"** section. **Read that for the content
work.** This sub-skill covers the part the parent doesn't: the **API contract**
when a country *lacks* the column, and **cross-country comparability**.

## How `labels=X` resolves (one paragraph)

`Country._relabel_j` (`lsms_library/country.py`) finds the country's food-label
table (`food_items`, else `harmonize_food`, from `categorical_mapping.org`),
resolves the column — `labels='Aggregate'` matches **`'Aggregate Label'`** first,
then bare **`'Aggregate'`** (both spellings are in use) — builds a
`{Preferred Label → Aggregate}` map and renames the `j` level. For
`Aggregate Label`, append the Preferred Label and Aggregate Label pairs from
`food_label_supplement` if present before checking coverage and ambiguity.
Burkina Faso (six names) and Niger (49) use this table for names served
outside the source dictionary. Keep these pairs out of raw lookups.
An empty source key can give a missing crop a name. `reaggregate`
(set by the caller, not the user) is `True` for the derived tables
(`food_expenditures`, `food_quantities`) → collapsed categories are **summed**;
`False` elsewhere incl. `food_acquired` → rename only, preserving per-`u`/`s`
rows. `Price` is never summed. `labels=None`/`'Preferred'` is a no-op.

Read-path diagnostics and refusal on scalar `labels=` (see
`docs/guide/label-selection.md` for the fields):

- A `j` the column does not label passes through unrenamed:
  `LabelPassThroughWarning`, `attrs['labels_unmatched']` (fatal under `LSMS_LABELS_STRICT=1`).
- A served `j` whose Preferred Label has more than one distinct target in the
  column raises `LabelAmbiguousError` **unconditionally** (`err.report` holds
  the conflicting targets; GH #787 ruling 2026-12-27, superseding R15 (a)). If
  you are curating an Aggregate column, a Preferred Label shared by two rows
  (Nigeria's crop rows reuse food Preferred Labels) must carry the same
  Aggregate on both, or `labels='Aggregate'` refuses immediately.

## The contract when a country lacks the column

At GH #2654, **10 of 22** providers of `food_acquired` have an Aggregate
column. Contract B (PR #550) specifies how each API level handles a request
when the column is missing.

| call | behaviour |
|------|-----------|
| `Country('Benin').food_acquired(labels='Aggregate')` | raises **`LabelUnavailableError`** (subclass of `KeyError`, so existing `except KeyError` and direct callers are unaffected), listing the available columns |
| `Feature('food_acquired')(labels='Aggregate')` | **drops** each country that can't honour it, emits **one** aggregated warning, and stamps `result.attrs['labels_unavailable'] = [...]` |

The cross-country call therefore **degrades loudly** — it does *not* silently
return only the curated countries (the pre-fix footgun: omissions looked like
build failures), and it does *not* mix granularities. **Always check the marker**
after a cross-country aggregate call:

```python
df = ll.Feature('food_prices')(labels='Aggregate')
dropped = df.attrs.get('labels_unavailable')   # None, or list of countries
```

**The raise-vs-degrade line in `_relabel_j` is load-bearing — keep it:**

- *missing curation* (no food-label table, or column absent) → `LabelUnavailableError` → degradable by Feature.
- *malformed table* (present but no `'Preferred Label'` key column) → **plain `KeyError`**: a genuine defect, must surface loudly.
- *misuse* (table has no `j` level to relabel) → **plain `KeyError`**.
  A table whose `j` is spelled by a declared `level_aliases` entry (`crop` on
  `crop_production` / `plot_inputs`) is not misuse: it is relabelled on that
  level under this same contract (GH #1964, ruling 2026-12-21).

Do **not** convert the malformed-table or no-`j` cases to
`LabelUnavailableError` to make a cross-country call "go green" — that would
degrade over a real bug.

## Coverage: who has the column

| group | countries | what they have |
|-------|-----------|----------------|
| ✅ ISA (8) | Burkina_Faso, Ethiopia, Malawi, Mali, Niger, Nigeria, Tanzania, Uganda | `Aggregate Label` |
| ✅ other panels (2) | EthiopiaRHS, GhanaLSS | `Aggregate` / `Aggregate Label` |
| ✗ EHCVM (5) | Benin, CotedIvoire, Guinea-Bissau, Senegal, Togo | only `Original Label` |
| ✗ other food dictionaries (5) | Cambodia, GhanaSPS, Guatemala, Panama, Serbia | no Aggregate column |
| ✗ neither food label table (2) | Nepal, Peru | none |

Burkina Faso has seven one-to-one name changes and no merges under GH #2654.
Equal distinct counts are expected there.

GhanaLSS gained its country column on 2026-09-17 (re-curated on the #935
wave->country crosswalk; PR #937 had keyed it on the leaked wave vocabulary):
four groups selected through the parent skill's β-spread gate
(`SkunkWorks/aggregation/ghana_gate.py`) — `Sugar (cubed/granulated)`,
`Malt Drinks`, `Macaroni/Spaghetti`, `Millet/Sorghum` — and the other 205
of its 215 Preferred Labels kept as named singletons, so `labels='Aggregate'`
maps 215 → 209. Its wave-level Aggregate columns are not live inputs to this
API. See `SkunkWorks/aggregation/ghanalss/validation.org` for the gate
results, the rejected candidates and the measured tradeoffs; curation does
not itself establish a welfare precision gain. The FCT crosswalk is
untouched.

Regenerate this if unsure:

```python
import lsms_library as ll
for c in ll.Feature('food_acquired').countries:
    cm = ll.Country(c).categorical_mapping or {}
    t = cm.get('food_items')
    if t is None:
        t = cm.get('harmonize_food')
    cols = [] if t is None else [x for x in t.columns if x != 'Preferred Label']
    print(c, ('Aggregate' in cols) or ('Aggregate Label' in cols), cols[:4])
```

## Adding the column to a country (contract-side checklist)

Design the buckets per the **parent skill's section** (β-spread test, carve-outs
— don't shortcut it). This checklist is only the mechanical + contract-aware
wrapper around that:

1. Add an **`Aggregate Label`** column to the country's `#+NAME: harmonize_food`
   (or `food_items`) table in `categorical_mapping.org`, one coarse group per
   `Preferred Label` row. Real shape (Malawi `Malawi/_/categorical_mapping.org`):
   ```org
   | Preferred Label       | GD Category | Aggregate Label     | ... |
   |-----------------------+-------------+---------------------+-----|
   | Tomato Sauce (Bottle) | Spices      | Spices & Condiments | ... |
   | Spices                | Spices      | Spices & Condiments | ... |
   ```
   Use the parent skill's `orgtbl.py` tooling to insert the column from a YAML
   keyed on `Preferred Label` (idempotent on re-run) rather than hand-editing
   every row — see parent "Designing the `Aggregate Label`" → "Tooling".
2. **Align to the cross-country vocabulary** (see below) before finalizing names.
3. Rebuild & verify the contract is now satisfied (config edit → v0.8.0
   content-hash auto-invalidates just this country; or `LSMS_NO_CACHE=1`):
   ```python
   c = ll.Country('Benin')
   agg = c.food_acquired(labels='Aggregate')          # must NOT raise now
   assert agg.reset_index()['j'].nunique() < c.food_acquired().reset_index()['j'].nunique()
   c.food_quantities(labels='Aggregate', reaggregate=True)   # derived: sums
   ```
4. Confirm the cross-country assembly drops nothing once the targeted countries
   all have it:
   ```python
   df = ll.Feature('food_acquired')(['Uganda','Benin'], labels='Aggregate')
   assert df.attrs.get('labels_unavailable') in (None, [])
   ```

## The cross-country comparability trap

The parent skill's β-spread test evaluates estimated loadings within
a country. It cannot establish whether two surveys mean the same thing by
`Maize`. A pooled demand system needs a separate comparison of names,
questionnaire scope and processing states across countries.

So, when adding the column to a batch of countries:

- Compare your proposed names with the countries in the coverage table.
  Reuse names where the concept and processing state match. Preserve literal
  harvest joins and list equivalent local spellings in the
  [ISA food guide](../../../../../docs/guide/isa-food-aggregate.md).
  The guide also distinguishes jointly tested groups from sparse families.
- Read `SkunkWorks/cross_country_label_harmonization.org` first — the shared
  food-group vocabulary is exactly the (still-unimplemented) design this trap
  motivates. Prefer extending a shared vocabulary over per-country invention.

## See also

- **Parent (bucket design): `add-feature/food-acquired/SKILL.md` → "Designing
  the `Aggregate Label` and `Aggregate (short)` columns".**
- Sibling: `add-feature/food-acquired/units/SKILL.md` (the `u` index).
- Contract code: `lsms_library/errors.py` (`LabelUnavailableError`),
  `Country._relabel_j` (`country.py`), the degrade loop in `feature.py`.
  Rationale: PR #550. `labels=`/`units=` semantics: `CLAUDE.md` → "Derived Tables".
