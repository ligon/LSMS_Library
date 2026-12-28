# Coverage Matrix

The library tracks data coverage and downstream-readiness as a ragged
**country × feature × wave** tensor. Each cell gets a *status tier* — from "no
source" through "builds with warnings" to "sanity-clean" — so you can answer two
questions at a glance:

- **Where is work still needed?** (the red, amber and magenta cells)
- **Which cells are safe to feed into downstream analysis?** (the greens: `sane` / `blessed`)

Both views use the committed snapshot (`.coder/coverage/latest.csv`).
For v0.21.0 we rebuilt the tables from source on 25 December 2026.
The auto-refresh banner tracks the separate scheduled job.

To interpret a `dropped` cell, check how the survey combines visits.
For example, Nigeria’s [annual consumption estimates](consumption.md)
for 2018–19 and 2023–24 cover both visits. They appear in `2019Q1` and
`2024Q1` respectively. The earlier visits, `2018Q3` and `2023Q3`, have
no separate consumption rows.

## Survey timeline

One bar per survey wave, years across, countries down. **Thickness** is how
many features the library grades for that wave; **colour** is the share of
those that are `sane`/`blessed`, on one green ramp. An outlined bar is a wave
we know about with nothing graded yet; a dashed outline is a country whose data
channel is blocked or unconfigured. Hover a bar for the counts.

<!-- COVERAGE_TIMELINE -->

## The tier ladder

Each tier is derived from existing machinery — `Wave.data_scheme` (coverage),
the built table's `t` index (drops), and
[`diagnostics.is_this_feature_sane`](../api/coverage.md) (readiness). Nothing
re-implements the sanity checks.

| Tier | Meaning |
|------|---------|
| `n/a` | No per-wave readiness applies — a feature with **no wave axis at all** (`panel_ids`, `updated_ids`), or a built table with no `t` index level. Note this is *not* the same as "built by a country-level script"; see [below](#country-level-tables-are-still-graded-per-wave). |
| `absent` | The feature applies to the country, but its source is **not declared for this wave**. An expected gap, not a defect. |
| `declared` | Source present for the wave; readiness not assessed (a coverage-only run). |
| `dropped` | Source **declared** for the wave but the wave is **missing/empty** in the built table — a silent-drop hazard, until [adjudicated](#adjudicating-a-dropped-cell). |
| `broken` | The country-level build raised, or the whole feature is empty. |
| `builds` | The wave slice is non-empty but fails a sanity check (`SanityReport.ok is False`). |
| `sane` | The wave slice is non-empty and passes every sanity check (warnings allowed). |
| `blessed` | `sane` **and** listed in the git-tracked blessing file `.coder/coverage/blessed.csv`. |
| `not-asked` | Adjudicated: the survey instrument genuinely never asked. Closed. |
| `asked-not-distributed` | Adjudicated: the instrument **did** ask, but the shipped extract does not carry the variables. An *acquisition* problem. |
| `correctly-empty` | Adjudicated `dropped`: declared and built, and empty because the instrument cannot support the feature for this wave. Closed. |

### Country-level tables are still graded per wave

Most tables are declared per wave, so `Wave.data_scheme` answers "is this
feature covered for this wave?" directly. Some are not: a country may build a
table from a single **country-level** `countries/{C}/_/{feature}.py`
(`materialize: make` in the country `data_scheme.yml`), declared in **no**
wave's `data_info.yml` at all. `Wave.data_scheme` then has nothing to say about
it, and asking it anyway returns "not declared" for every wave.

Such a table is not `n/a` and it is certainly not `absent` — it usually carries
a `t` index level naming exactly the waves it serves. So the grader reads
coverage off the **built table's own `t` values**:

- a wave present in `t` is graded normally (`sane` / `builds` / `blessed`);
- a wave absent from `t` is `absent` — the country-level script does not serve
  it, and nothing declared it either;
- a wave absent from `t` is **never** `dropped`. `dropped` means "declared for
  this wave, then missing from the build", and a wave that declares nothing
  cannot have dropped anything;
- if the country-level build *raises*, every wave is `broken`, not `absent`;
- a country that ships a `_/{feature}.py` but declares the feature **nowhere**
  is `undeclared`, not `broken` — nothing was wired, so nothing is built.
  (Guatemala and Panama both carry a `_/nutrition.py` they never declare. The
  old allowlist built it anyway, filed the resulting `AttributeError` as
  `broken`, and left two rows on one `(country, feature, wave)` key.)

A `--no-readiness` (coverage-only) run has no built table to read, so it reports
these cells `declared`: config knows the country declares the feature, and
cannot know which waves it serves.

!!! note "Why this is a test and not a list of feature names (GH #818)"
    Country-level-ness is a property of the `(country, feature)` **declaration**,
    not of the feature name. `community_prices` is per-wave in seven countries
    and country-level in exactly one — EthiopiaRHS, whose
    `_/community_prices.py` serves six of its eight waves with 2,691 rows. Under
    the hand-maintained name allowlist that preceded this, all eight of those
    waves graded `absent` ("source not declared for wave"): a built, working
    cell parked in the **live work queue**, which is how the bug surfaced (a
    reader inventorying price sources skipped the country). The allowlist was
    only ever right for whoever last remembered to edit it. The test is
    `_has_country_level_feature()` **and** "declared by no wave" — both halves,
    since a country script alone does not make a feature country-level (Nigeria
    has both kinds), and "declared by no wave" alone is just an
    un-written-config `absent` (Nepal, Peru).

    Only `panel_ids` and `updated_ids` are still keyed by name: they return
    dicts, not DataFrames, so there is no `t` to slice and no wave axis to grade.

### A `sane` cell can be 100x off: the cross-wave scale note (GH #830)

Every readiness check is a **shape** check on one wave's slice — present,
non-null, typed, uniquely indexed. None of them asks whether a wave's numbers
are on the same *scale* as the waves beside it. Uganda 2015-16 shipped its crop
sale value `a5aq8` divided by 100 (GH #829): every row correctly typed and
indexed, every shilling figure one percent of its neighbours', graded `sane`.

So the grader now compares, for every **monetary** column of a table, each
wave's median (of positive values) to its adjacent waves' and attaches a
`warn: scale_ratio[...]` note to the cell's `detail` when the wave is more than
5x above or below **every** comparable neighbour. The note names the column,
the wave's median and support, the neighbours' medians and the ratio. **It does
not change the tier** — inflation, item mix and instrument changes all move a
median legitimately, so this is a work queue, not a verdict. The same records
reach the audit harness as `scale` findings (`bench/feature_audit/scan.py`),
and `coverage_matrix.monetary_scale_breaks(df, country, feature)` returns them
for any frame.

Three design points, so the check is not misread:

- **Which columns are monetary is `currency._monetary_columns`**, the registry
  `convert()` already uses — the built-in seed plus every `monetary: true` flag
  in `data_info.yml` / a country's `data_scheme.yml`. `crop_production.Value_sold`,
  the #829 column, carries no YAML flag at all and is monetary only through the
  seed; a YAML scan would have missed the motivating case.
- **A redenomination is a currency fact, not an allowlist.** Two adjacent waves
  whose ISO codes differ (`currency_for(country, wave)`, driven by the
  `Currency: overrides` block — GhanaLSS GHC→GHS at 2007, Tajikistan TJR→TJS at
  2000, Peru PEI→PEN at 1991) are incommensurable and are not compared. There is
  deliberately **no list of cells** that may jump.
- **5 is a stated tolerance, not a discovered boundary.** Uganda's genuine
  adjacent ratios run 1.0–1.7 over ten years of inflation; the #829 defect sat
  at 0.01. Each wave needs 30 positive values to be judged or to serve as a
  reference (the Site Q floor). Where the table has a `j` level the ratio is the
  median over items of the per-item ratio (robust to a wave that sold more
  coffee and fewer beans), falling back to pooled medians below 3 shared items.

What it **cannot** see, stated: a break that *persists* (waves A, B on one
scale, C, D on another) leaves every wave agreeing with one neighbour, so
nothing is reported; and a frame with exactly two comparable waves reports both,
because with one neighbour each the grader cannot say which is wrong.

A `sane` tier still does not establish item coverage or correct unit labels,
and an unconfigured redenomination can be a persistent break that this test
misses. Each neighbour's ratio form (`per-item[k]` or `pooled`) is carried in
`neighbour_forms` and printed beside its median; the record's summary `form`
is `mixed` if they differ. The displayed medians are always pooled levels.

The approved first increment retains the fixed fivefold, warning-only
threshold without CPI or elapsed-year adjustment. The independent October 14
review found **four records across three of 87 warm monetary country-tables**:
GhanaLSS `community_prices.Price` (1998-99, 5.56x), GhanaLSS
`food_acquired.Price` (1991-92, 0.16x), and GhanaSPS
`crop_production.Value_sold` (2009-10, 0.167x; 2017-18, 6.0x). The review
attributes the two GhanaLSS records to inflation across a seven-year gap;
the GhanaSPS instrument/level difference remains unadjudicated. These are
triage notes, not four established errors. Persistent-break detection,
`community_prices` comparison grain, and gap-aware tolerance remain #830
follow-ups; the census and its provenance are in
`.coder/ledger/830-grader-scale.md`.

## Adjudicating an `absent` cell

`absent` alone says only *"the feature is not declared for this wave."* That
conflates states that could not be more different, and until they are separated
the number can never reach zero:

| verdict | meaning | closes the cell? | routes to |
|---|---|---|---|
| `todo` | the data **is** there; nobody wrote the config | no — stays `absent` | `add-feature` |
| `asked-not-distributed` | asked, but the extract lacks it | **yes** | acquisition / `add-wave` |
| `not-asked` | genuinely never asked | **yes** | closed forever |
| `unsure` | a required check could not be run | no — stays `absent` | human / OCR |

Verdicts live in the git-tracked `.coder/coverage/absent_verdicts.csv`:

```csv
country,feature,wave,verdict,checks_run,evidence,adjudicated_by,date
Albania,shocks,2005,todo,C1;C2,Data/migrationE_cl.dta m6e_q00 = 'Type of Shock Code' (10 types),sue,2026-07-12
```

### `undeclared` — the feature a country never declared (GH #724)

`absent` means *"declared for other waves of this country, but not this one."*
It cannot describe a feature the country declares **nowhere**, and until #724
the matrix emitted **no row at all** for that case — its feature axis came from
each country's own `data_scheme`. GhanaSPS therefore reported **21/21 = 100%
`sane`** while ~300 of its 328 tracked source files sat unwired.

That is the same failure the matrix already fixed one level up, where a country
directory holding microdata but no `_/data_scheme.yml` is surfaced as
`unconfigured` rather than omitted: *a denominator that omits the work you have
not started is not a denominator.*

The coverage matrix grades every country against the **`Feature Vocabulary`**
in `lsms_library/data_info.yml`. For example, `employment_screens` covers
work questions and `labor` covers job records. A country can provide
one without the other. For each feature a country does not declare,
the matrix shows one row with a **blank wave**. A verdict can add
evidence even when the grade stays `undeclared`.

Adjudicate it exactly like `absent`, with a blank `wave` in
`.coder/coverage/absent_verdicts.csv`:

| verdict | effect on an `undeclared` cell |
|---|---|
| *(none)* | stays `undeclared` — an open, un-triaged gap |
| `todo` | stays `undeclared`, but carries its evidence forward |
| `unsure` | stays `undeclared`, and records why the check could not run |
| `not-asked` / `asked-not-distributed` | **closes it** — evidence mandatory, C4 required |

`todo` deliberately does **not** relabel the cell `absent`: that would assert
the country declares the feature somewhere, which is false.

> **A cheap-layer run will not write the snapshot.** `--no-readiness` (i.e.
> `make matrix-coverage`) grades every cell `declared`, and the snapshot
> upserts by `(country, feature, wave)` — so writing it to
> `.coder/coverage/latest.csv` silently **downgrades** every readiness tier it
> touches (measured: 1,217 `sane` + 138 `builds` + 39 `dropped` + 8 `broken`
> became `declared` in one run). It now refuses the default snapshot and needs
> an explicit `--snapshot PATH`.

### Evidence is not optional

A **closing** verdict (`not-asked` / `asked-not-distributed`) is a *permanent,
unsupervised write*: it removes a cell from the work queue with nobody
reviewing it. So `load_verdicts()` **refuses** a closing verdict whose
`evidence` field is empty, and warns.

This is not defensive pedantry. It already went wrong:
`Albania/_/data_scheme.yml` asserted *"earlier waves have no shocks module"* —
and Albania 2005's `migrationE_cl.dta` carries `m6e_q00 = 'Type of Shock Code'`
with ten shock types. The claim was false, nobody could catch it (nothing
recorded *how* it was reached), and it silently suppressed work on ~5 cells.

**An unevidenced negative is unfalsifiable, and therefore permanent whether or
not it is true.**

### The four checks

A cell may be closed only when **all applicable** checks were run and all came
back negative. Record which ran in `checks_run`. A check you *cannot* run makes
the verdict `unsure` — silence is never evidence.

1. **C1 — variable/value-label sweep.** Metadata-only reads across every source
   file for the wave. Be extension-agnostic (LSMS ships Stata as `.tab`, SPSS as
   `.sav`) and **search in the instrument's own language** (French, Spanish,
   Portuguese). Distinguish *"no labels found"* from *"the files carry no labels
   at all"* — the latter means the check did not run.
2. **C2 — sibling-wave differential.** Necessary whenever the country has the
   feature for another wave, but **never sufficient**: module vocabularies change
   completely between waves (Iraq's 2007 `"Problem: theft"` shares no words with
   2012's phrasing, yet both waves have the module).
3. **C3 — Harmonized LSMS-ISA Ag cross-check.** `countries/Harmonized_LSMS-ISA_Ag/lsms_ag.parquet`
   (7 ISA countries). **Positive-only**: a non-null harmonized column proves the
   concept was asked; a *null* one proves nothing — it means the WB harmonizers
   didn't code it.
4. **C4 — the questionnaire. Mandatory before any permanent close.**
   *Absence in the shipped `.dta` is not absence in the instrument.* Every
   data-side check can be defeated by a data-*distribution* gap, so no amount of
   data-side evidence may close a cell as `not-asked` — only the questionnaire
   can separate `not-asked` from `asked-not-distributed`, and those route to
   completely different queues.

## Adjudicating a `dropped` cell

`dropped` means *"declared for this wave, empty in the build"* — the
silent-drop bug class. But a wave whose instrument **cannot support** the
feature produces exactly the same shape, and so does a wave whose data supports
it but whose construction nobody has written yet. Until GH #781 one label did
all three jobs, so a deliberate fix (GH #770 stopped inventing a constant
"price" for value-only waves) read as six new defects with no way to say
otherwise.

| verdict | meaning | closes the cell? |
|---|---|---|
| `correctly-empty` | the instrument does not support the feature for this wave (value without quantity; a module that asks a different question) | **yes** → tier `correctly-empty` |
| `empty-pending-machinery` | computable in principle from what the survey recorded; the construction is not built yet | no — stays `dropped`, carrying its evidence |
| *(none)* | the silent-drop bug the tier was named for | no — a defect |

**Same file, keyed by tier.** These verdicts go in
`.coder/coverage/absent_verdicts.csv` beside the `absent` ones — one file, one
loader, one evidence rule. Which half of the vocabulary applies is decided by
the cell's tier when it is graded, not by the file: `todo` / `unsure` /
`not-asked` / `asked-not-distributed` adjudicate `absent` and `undeclared`
cells; `correctly-empty` / `empty-pending-machinery` adjudicate `dropped`
cells. A verdict filed against a cell of the other tier is **inert**: it does
not close the cell, and the cell's detail says so. (A stale `not-asked` on a
wave someone later declared, and which builds empty, must not hide a live
defect.)

**Evidence is required**, exactly as for `not-asked`: `load_verdicts()`
refuses a `correctly-empty` row with an empty `evidence` field. The checks:

1. **D1 — the built source table.** Measure, for the wave, what the feature
   needs and where it is populated (for `food_prices`: a physical quantity, or
   a reported unit price; `u='Value'` rows have neither — their `Quantity` *is*
   the expenditure).
2. **D2 — every mode of the feature.** The matrix grades the default call. A
   cell empty only in the default mode while another mode serves real values is
   **not** `correctly-empty`: the instrument supports the feature.
3. **C4 — the questionnaire. Mandatory before `correctly-empty`**, for the
   same reason as above: the shipped data cannot tell you what the instrument
   asked. If the PDF has no text layer, read the page images; if no check can
   be run, close nothing — the cell is already in the queue, so there is no
   `unsure` for this half.

**A close goes inert by itself.** A `correctly-empty` verdict applies only
while the cell is `dropped`. If a later change populates the wave (a
registered derivation, an imputation layer), the cell grades on its rows and
the verdict stops applying — nobody has to remember to withdraw it.

Worked example — GhanaLSS `food_prices`:

| wave | verdict | why |
|---|---|---|
| 1987-88, 1988-89 | `correctly-empty` | Section 12A asks *"How much have they spent?"* and 12B *"How much would it cost to buy the amount they ate?"* — amounts only. Every `food_acquired` row is `u='Value'`; every `food_prices` mode is empty, `unitvalue` included since GH #1129 (it used to serve the identical 1.0 of `Value / Value`). |
| 1991-92 | `empty-pending-machinery` | Purchases are value-only, but Section 8H records a quantity and a per-unit sale price for own produce, and `food_prices(units='kgprice')` already serves 28,754 rows (GH #1509, 2026-11-12, made the kg factors read purchases only, which left 15,028; its two disclosed non-purchase fallback rungs, `item_unit_nonpurchase` and `unit_nonpurchase`, bring the count back to 28,754). Only the default `kgvalue` mode is empty, because the 8H farmgate valuation was deliberately not extended to GLSS3. |

A feature that is empty in **every** wave grades `broken`, not `dropped`, and
is not adjudicable here.

## Capability: adjudicate at acquisition, not by archaeology

Probing an `absent` cell is expensive, and it is usually rediscovering something
that was knowable the day the survey was acquired. South Africa's General
Household Survey has no consumption module; once it lands,
`South Africa / food_acquired / 2015` will grade `absent`, someone will file it
as a gap, and a probe will eventually establish a fact the WB catalog told us
up front.

So `lsms_library/capability.py` records what a **series** measures at
acquisition time:

```python
SeriesCapability(
    country="South Africa", series="GHS",
    provides=("household_roster", "housing", "individual_education", ...),
    lacks=("food_acquired",),
    validation=CATALOG_ONLY,
    evidence="WB catalog id 2773: topics are 'employment', 'unemployment', "
             "'LABOUR AND EMPLOYMENT', 'DEMOGRAPHY AND POPULATION' -- no "
             "consumption/expenditure topic ...",
)
```

`proposed_absent_verdicts(country, series, waves)` turns each `lacks` entry into
`absent_verdicts.csv` rows — one per `(feature, wave)` — in the schema
`load_verdicts()` already reads. The probe sweep then only has to adjudicate the
cells we inherited *without* a capability record: a shrinking set, not a
permanent tax.

### A capability record may NOT close a cell on catalog metadata

This is the whole discipline, and it is easy to get wrong. A capability asserted
from a **cataloguer's topic list** is not C4. It is good evidence for *where to
look*; it is not evidence that a question was never asked. Closing a cell on it
would be the Albania mistake with better paperwork.

So each record carries a **validation level**, and the verdict is *derived from
it* — never chosen by the caller:

| `validation` | established by | proposes | closes? |
|---|---|---|---|
| `catalog-only` | WB catalog topics / abstract | `unsure` | **no** |
| `data-validated` | C1 label sweep over the shipped extract | `unsure` | **no** |
| `questionnaire-validated` | **C4 — the questionnaire was read** | `not-asked` | **yes** |

`data-validated` deliberately does not close either: a negative label sweep is
exactly as consistent with `asked-not-distributed` as with `not-asked`. That is
precisely why C4 exists.

An `unsure` row is still worth writing — it turns "nobody has looked at this"
into "we have a catalog-level expectation, unconfirmed", and it carries the
evidence forward so the probe does not start cold. It simply cannot close
anything.

**Upgrading** a series from `catalog-only` to `questionnaire-validated` — one RA,
one PDF — is what converts its `unsure` rows into permanent `not-asked`. That is
a bounded human step **per series**, not per cell, and it is the only step that
may close a cell.

`capability.audit()` enforces the invariant; `tests/test_capability.py` proves a
`catalog-only` record cannot close a cell through the real `load_verdicts()`.

## Blessing a cell

`sane` and `blessed` answer different questions:

- **`sane`** — *the automated checks passed.* No human has necessarily looked at
  a single number.
- **`blessed`** — *a human read the actual numbers for this cell and believes
  them.*

For anything feeding published analysis, `sane` is not enough. A feature can
build cleanly, pass every sanity check, and still be quietly wrong — wired to
the wrong source column, or carrying a unit conversion nobody verified.

**The rule: if you used a cell in real analysis and looked at its numbers, bless
it in the same PR.**

```csv
country,feature,wave,blessed_by,date,note
Uganda,food_expenditures,2019-20,ligon,2026-07-12,used in demand estimation; totals reconcile
```

`wave` is blank for country-level features. Only `country`, `feature`, and
`wave` are read by the matrix — `blessed_by` / `date` / `note` are provenance
for humans, and they are what make a blessing auditable rather than a bare
assertion.

Blessings accrete; they are never bulk-seeded. An empty blessing file is honest.
A file full of blessings nobody actually gave is worse than no file at all,
because it would make `blessed` a synonym for `sane` and destroy the only
distinction the tier exists to draw.

!!! warning "Do not put `#` comments in `blessed.csv`"
    `load_blessed()` reads it with `pd.read_csv(..., keep_default_na=False)` and
    no `comment=` argument, so a comment line is parsed as a **row** — a phantom
    blessed cell. Header and data only.

The grid cell shows a worst-first glyph tally over a country's waves
(e.g. `⚠2 ✓5 –1` = 2 `builds`, 5 `sane`, 1 `absent`) and is coloured by the most
actionable tier present.

## Generating / refreshing the matrix

```bash
make matrix              # full readiness cube (heavy first run; cache-cheap after)
make matrix C="Uganda Malawi"   # scope to countries (C=) / features (F=)
make matrix-coverage     # coverage layer only — no builds, no data access
```

`make matrix` writes the committed journal `.coder/coverage/latest.csv` and a
self-contained HTML readout under `bench/results/<date>/matrix.html`.

!!! note "Authoritative runs use a clean cache"
    Readiness is graded by building each feature. A **warm cache** reflects
    whatever is cached, which can surface stale-cache hazards (e.g. a stale
    script-path wave parquet reporting a feature `broken`). For a canonical
    "ready from source" snapshot, build each country from a cleared cache
    (`lsms-library cache clear --country <C>` first). The committed snapshot is
    produced this way.

### Checking counts after a coverage change

When adding a wave, an instrument or a sample, compare the new build with
the published counts. Include the features derived from the changed inputs.
A wave can keep its `sane` grade even when the number of households changes
substantially. For example, Tanzania’s second food instrument increased
2020–21 expenditure rows from 4,694 to 60,010.

Run this comparison from the root of a checkout containing the published
snapshot. Use the library from that checkout, unset `LSMS_COVERAGE_SNAPSHOT`
and make sure you have access to the survey data for the readiness build.
The CSV can mix counts stored as text with blank cells. Compare counts
as nullable integers to keep a missing count distinct from zero.

```python
import lsms_library as ll

countries = ["Tanzania", "Burkina_Faso"]
foods = ["food_acquired", "food_expenditures", "food_prices", "food_quantities"]
keys = ["country", "feature", "wave"]
cols = ["n_rows", "tier", "detail"]

def cells(frame):
    scope = frame.country.isin(countries) & frame.feature.isin(foods)
    out = frame.loc[scope].set_index(keys, verify_integrity=True)[cols].sort_index()
    out["n_rows"] = out["n_rows"].replace("", None).astype("Int64")
    return out

published = cells(ll.coverage())
built = cells(ll.coverage(refresh="readiness", countries=countries, features=foods))
old, new = published.align(built)
print(old.compare(new, result_names=("published", "built")))
```

Review added and missing cells and any changes to counts or warnings.
Reconcile unexpected differences with the source, including the recall
period and the unit of observation. Merge only verified cells with
`save_snapshot(verified_cells, merge=True)` from
`lsms_library.coverage_matrix`, passing the original columns including
the three keys. Keep manual verdicts and blessings subject to their own
review. Check the journal diff for unrelated changes before committing.

### Publishing a refreshed snapshot

The page on this site is rendered from the committed `latest.csv` at docs-build
time, and **the docs site only deploys on a push to `master`**. So the full loop
to refresh what readers see is:

1. **Rebuild authoritatively** — clear caches, then build. For the whole cube,
   the per-country clean-cache builds parallelise well (one country per job);
   for a spot refresh, scope with `C=`:
   ```bash
   lsms-library cache clear --country Uganda   # repeat per country, or clear all
   make matrix C="Uganda"                       # omit C= for the full cube
   ```

    !!! note "A scoped run upserts; it does not replace"
        `save_snapshot()` **merges** on `(country, feature, wave)`, so
        `make matrix C="Uganda"` updates Uganda's cells and leaves every other
        country's alone. Before 2026-07-12 it replaced the file wholesale --
        which meant that following this very procedure with `C=` committed a
        67-cell snapshot over the authoritative 1849-cell one. A partial
        measurement must never be able to erase a complete one.
2. **Commit the journal** (it is tracked despite the global `*.csv` ignore):
   ```bash
   git add .coder/coverage/latest.csv
   git commit -m "data(coverage): refresh matrix snapshot"
   ```
3. **Land it on `master`** via the normal `development → master` flow. That push
   triggers `mkdocs build` + deploy (`ci.yml` `docs` job, gated to `master`), and
   the page re-renders from the new CSV — no data access needed in CI.

### Automated refresh (opt-in, Savio)

The loop above can run unattended via two self-resubmitting Slurm jobs in
`bin/` — used because Savio disables both `scrontab` and user `crontab`, so the
Slurm scheduler itself becomes the cron (each run `sbatch`s its own successor).
They are **off until seeded**:

```bash
# weekly warm/incremental refresh + monthly authoritative (clean-cache) reseed,
# each set to retire on COV_EXPIRES unless renewed:
sbatch --export=ALL,COV_EXPIRES=2026-12-25 bin/coverage_refresh.sbatch
sbatch --export=ALL,COV_EXPIRES=2026-12-25 bin/coverage_reseed.sbatch
```

Properties (see `bin/coverage_lib.sh`): builds in a **dedicated clone** (never
your checkout); **change-gated** (skips the build unless `countries/**` or the
matrix code changed); **connectivity-gated** (most-but-not-all nodes reach
GitHub — a bad node is skipped, never breaks the chain); pushes to `development`.

It **tells you before it retires**: ~21 days before `COV_EXPIRES` it opens a
GitHub issue (which emails you), and this page shows a freshness/expiry banner
that escalates as the date nears. Stop it anytime with
`touch ~/.lsms_coverage_refresh.STOP`; renew by re-seeding with a later
`COV_EXPIRES`. Check the schedule with `squeue -u $USER` (a pending future job).

## Reading it from Python

**If you installed a wheel**, `ll.coverage()` reads the snapshot the wheel
carries: the `.coder/coverage/latest.csv` of the commit it was built from,
shipped as `lsms_library/coverage_snapshot.csv` (GH #2093). That file is a
git-ignored copy which `make package-snapshot` (and the publish workflow)
stages immediately before a build, and `scripts/check_wheel_snapshot.py`
refuses a wheel or sdist whose copy differs from the journal; the journal
stays the only tracked copy. Releases
before the one carrying #2093 ship no snapshot; for those, download the raw
`.coder/coverage/latest.csv` at the release tag and pass it as
`ll.coverage(snapshot="latest.csv")`, or set `LSMS_COVERAGE_SNAPSHOT` to its
absolute path.

The order is: an explicit `snapshot=` path, then `LSMS_COVERAGE_SNAPSHOT`,
then `.coder/coverage/latest.csv` in the working directory, then in the
parent of the imported package directory (a checkout), and last the copy in
the package. A path you name is used as given, so a missing one raises
`FileNotFoundError` rather than falling back. A different checkout in the
working directory can supply counts from another revision.

Both refresh modes bypass the CSV. Use `refresh="coverage"` to see what
the configuration declares without accessing survey data. Use
`refresh="readiness"` to build the tables and check their row counts and
readiness grades.

```python
import lsms_library as ll

ll.coverage()                       # the committed snapshot (last `make matrix`)
ll.coverage(refresh="coverage")     # live coverage layer — config only, no builds
ll.coverage(refresh="readiness")    # recompute the full cube in-process (heavy)
```

See the [Coverage API reference](../api/coverage.md) for details.

## Status snapshot

Each cell of the grid is a **strip of one segment per wave** (oldest to newest);
the segment's colour is that wave's tier. Colour carries the state -- there is
no text in the cells -- so read it with the legend: greens are safe, amber
builds with a failing check, reds are defects, magenta is work not started,
blues are acquisition problems, greys are gaps (light = the live `absent`
queue, blue-grey = adjudicated `not-asked`, khaki = adjudicated
`correctly-empty`). Hover a cell for the wave-by-wave
reading; the table view underneath is the same data as text.

<!-- COVERAGE_MATRIX -->
