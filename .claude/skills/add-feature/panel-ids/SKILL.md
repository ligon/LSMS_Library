---
name: panel-ids
description: Use this skill to add panel household ID linkage to an LSMS-ISA country. This skill should be used when a user wants to enable tracking of the same households across survey waves, allowing panel data analysis. Requires the add-feature skill for general workflow.
---

# Add Panel IDs to LSMS Country

This skill provides guidance for adding the `panel_ids` feature, which links household identifiers across survey waves so the library can track the same physical household over time.

## What panel_ids does

Each LSMS-ISA wave assigns households a wave-specific identifier (e.g., `case_id` in wave 1, `y2_hhid` in wave 2). The `panel_ids` feature creates a crosswalk mapping each wave's IDs back to the baseline wave's IDs. The library's `id_walk()` function then uses this mapping to give every household a single canonical ID across all waves.

**Output:** `panel_ids.json` and `updated_ids.json` in the country's `_/` directory.

## Key concepts

### Not all waves are panel-linked

Many LSMS-ISA countries have waves from **different survey programs** that cannot be linked:

| Country | Panel waves | Non-panel waves | Why |
|---------|------------|----------------|-----|
| Malawi | IHS3 2010-11 → IHPS 2013-14 → IHS4 2016-17 → IHS5 2019-20 | IHS2 2004-05 | Different survey instrument |
| Ethiopia | ESS W1-W3 (2011-12 → 2015-16) | ESS W4 (2018-19) | New sample drawn |
| Nigeria | GHS W1-W5 (2010-11 → 2023-24); W4 partial refresh, continued in W5 | NLSS 2018-19 (separate program) | GHS long-panel and refresh cohorts differ; NLSS is a different, cross-sectional survey |
| Niger | ECVMA 2011-12 → 2014-15 | EHCVM 2018-19 | Different program |
| Mali | — | EACI 2014-15, 2017-18 | Not longitudinal |
| Mali | EHCVM 2018-19 → 2021-22 | — | Only within EHCVM |
| Burkina Faso | EHCVM 2018-19 → 2021-22 | EMC 2014 | Different program |
| Benin | EHCVM 2018-19 → 2021-22 (`PanelHH = Panel`, identity on `(grappe, menage)`, less a registered exception: a household whose whole pre-loaded roster is recorded as gone) | — | 2021-22 adds new households beside the panel ones (GH #1705) |
| Togo | EHCVM 2018 → 2021-22 (`panel == 1` in the weights file `ehcvm_ponderations_tgo2021.dta`, identity on `(grappe, menage)`) | — | The cover's `PanelHH` disagrees with `panel` on 540 recurring numbers; the weights file governs, with 29 households corrected by name from their rosters (GH #2748) |

Nigeria's repository folder `2018-19/` is **GHS-Panel Wave 4**, not the
separate same-year NLSS. Its [recorded provenance](../../../../lsms_library/countries/Nigeria/2018-19/Documentation/SOURCE.org)
identifies [catalog 3557](https://microdata.worldbank.org/index.php/catalog/3557);
`2023-24/` is [GHS-Panel Wave 5, catalog 6410](https://microdata.worldbank.org/index.php/catalog/6410).
W4 combines continuing long-panel households with a newly drawn refresh
cohort; W5 continues both cohorts. Refresh households form a new panel baseline,
not a non-panel survey. See the country's [sampling and panel-crosswalk notes](../../../../lsms_library/countries/Nigeria/_/CONTENTS.org).
The committed crosswalk spans all ten rounds and links only households recorded
as interviewed at both ends, each round from its own cover
([GH #1264](https://github.com/ligon/LSMS_Library/issues/1264)). `old_new`, not
survey-program membership or overlapping numeric IDs, is what authorizes a W4/W5
link: refresh households start their own chain at `2018Q3`.

**Always check the World Bank catalog** for each wave to determine if it's part of a panel.

### ID stability patterns

Three patterns for how household IDs work across waves:

1. **Stable IDs** (simplest): The same recorded household ID persists across waves. Nigeria's `hhid` is stable, so every link and `updated_ids` map is an identity; a stable id alone still does not establish a link, which also needs `old_new` (W4/W5) and an interview at both ends (`countries/Nigeria/_/panel_ids.py`, GH #1264).

2. **New IDs with backward link** (most common): Each wave assigns new IDs but includes a variable linking to the previous wave's ID. Examples:
   - Malawi: `y4_hhid` (current) → `y3_hhid` (previous) in the cover sheet
   - Uganda: `hhid` (current) → `hhidold` (previous) in GSEC1
   - Ethiopia: `household_id2` (current) → `household_id` (W1 baseline)

3. **Composite IDs** (West Africa): Household ID is constructed from `grappe` (cluster) + `menage` (household number). The same household keeps the same grappe+menage in the panel wave, but the construction method or variable names may change.

### Disjoint sub-panels

Some countries split their sample into sub-panels tracked in different
subsequent waves.  Tanzania is the key example:

- **2014-15** drew both an "Extended Panel" (~20% of the 2008-13
  cohort) and a "Refresh Panel" (entirely new sample).
- **2019-20** followed the Extended Panel only.
- **2020-21** followed the Refresh Panel only, plus an urban booster.

These sub-panels have **zero household overlap by design**.
`panel_attrition()` correctly shows 0 in the cross-cell.  The
`y4_hhid` in the 2020-21 data uses refresh panel numbering
(e.g. `1000-001`) which matches `r_hhid` values first appearing in
2014-15 --- not the extended panel `r_hhid` values (`0001-001`).

Check the World Bank's Basic Information Document for each wave to
determine if sub-panel splits exist.

### Household splits

Some surveys track household splits --- when one household divides
into two.  The split-off household gets a new ID but its `previous_i`
points to the original household.  The library's `update_id()`
function handles this by appending `_1`, `_2` suffixes.

Niger uses an `extension` variable: `0` = same household same
location, `1` = same household moved, `2` = split-off.

Tanzania 2008-15: within the multi-round UPD4 data, multiple UPHIs
can share the same `r_hhid` in early rounds and diverge later.  The
suffix of an `r_hhid` (`01` in round 2, `001` in rounds 3-4) means
"holds member 1 of the household it came from" (almost always), **not** "is the
original household".  `map_08_15()` links those households, some of
them split-offs.  In `Tanzania/_/panel_ids.py`, `repair_2008_15()`
then removes links between households with no person in common, and
`follow_head()` gives every household the id of the one its head headed
in the round before (GH #2425).

**Check a new crosswalk person by person.**  Count, for every pair of
rounds, the links in which nobody appears on both rosters.  A
household number that looks like an earlier one, or a rank, is not
evidence of a link: Tanzania had 87 such links and passed
`check_panel_consistency`.

## Implementation patterns

### Pattern 1: YAML-driven (preferred for simple cases)

Add `panel_ids:` to each wave's `data_info.yml`:

```yaml
panel_ids:
    file: Panel/hh_mod_a_filt_19.dta
    idxvars:
        i: y4_hhid
    myvars:
        previous_i: y3_hhid
```

And to `data_scheme.yml`:
```yaml
panel_ids:
    index: (t, i)
    previous_i: str
```

Works when: the cover sheet has a simple current_id → previous_id mapping.

### Pattern 2: Legacy Waves dict + script

For complex cases, define a `Waves` dict in `{country}.py` and a `panel_ids.py` script:

```python
# In ethiopia.py:
Waves = {
    '2011-12': (),  # baseline — no previous
    '2013-14': ('sect_cover_hh_w2.dta', 'household_id2', 'household_id'),
    '2015-16': ('sect_cover_hh_w3.dta', 'household_id2', 'household_id'),
    '2018-19': (),  # new sample — no linkage
}
```

Each tuple: `(cover_file, current_wave_id, previous_wave_id)`. Empty tuple = no linkage (baseline or new sample).

```python
# panel_ids.py:
from ethiopia import Waves
from lsms_library.local_tools import panel_ids
D, updated_ids = panel_ids(Waves)
# ... write to JSON
```

Add `panel_ids: !make` to `data_scheme.yml`, and a **`.PHONY: panel-ids`
maintainer target** to the Makefile -- *not* a rule making `panel_ids.json`.
See "How the crosswalk is persisted" below; this distinction is load-bearing.

### Pattern 3: Custom function (for complex ID construction)

Tanzania's 2008-15 multi-round file and Niger's composite IDs need custom Python:

```python
# Tanzania: map_08_15() groups by UPHI (universal panel ID) and shifts r_hhid
# Niger: parse hhid="grappe-menage-extension", zero-pad, handle splits
```

## How the crosswalk is persisted (GH #914, #894)

**The committed JSON is a SOURCE, not a build product.** `panel_ids.json` and
`updated_ids.json` are git-tracked, ship in the wheel, and are regenerated only
by a deliberate maintainer action:

```sh
make -C lsms_library/countries/{C}/_ panel-ids   # then review the diff
```

That is design **A**, and it is the convention (#894). A panel crosswalk is a
*harmonization decision*, not a derived measurement: it is small (GhanaLSS is
714 mappings, 4 ms to recompute), identical for every user, and the input to
every longitudinal result -- so it belongs where a change to it shows up as a
reviewable line-level diff. All thirteen panel countries do this: Benin,
Burkina_Faso, Ethiopia, EthiopiaRHS, GhanaLSS, Malawi, Mali, Niger, Nigeria,
Senegal, Tanzania, Togo, Uganda.

**Adding a panel country that has no `_/Makefile`** (Benin, GH #1705): the
`panel-ids` target needs one, and a Makefile is not inert. Once it exists,
`Wave.grab_data` builds every script-path wave table with
`make -s ../<wave>/_/<table>.parquet` instead of running the script itself, so
the Makefile must carry a `../%/_/<table>.parquet: ../%/_/<table>.py` rule for
every wave script (recipe `(cd $(@D) && python <table>.py)`), or those tables
stop building. Verify cold that every table is frame-equal before and after.

Malawi and Nigeria were design **B** (per-wave `data_info.yml` wiring, cache
parquet only) until #894. `Country._compute_panel_ids` still branches on which
it got -- A returns a `dict`, B a `DataFrame` that `panel_ids(df)` converts --
and both backends now read the existing JSON/parquet candidates first (GH #1468).
When every candidate is absent, valid per-wave blocks retain the B fallback;
runtime fallbacks never execute the offline crosswalk publishers. Malawi's
`panel_ids.py` reads the same per-wave
`panel_ids:` blocks (Pattern 1 above), builds the frame exactly as the YAML path
did (`format_id` on both ids, source-file row order, which decides who keeps the
bare id in a split), and calls `panel_ids(df)`; the dicts were verified equal to
design B's. Nigeria's did too until #1264, which needed each round's own cover
and an interview gate on a second file. A block can express neither, so Nigeria's
blocks are gone and its script (Pattern 3) holds the wiring; leaving them would
have made the make backend serve a different crosswalk from the committed one
before #1468 made both backends use the same source reader.
`tests/test_panel_ids_persistence.py::DESIGN_B_PENDING` is now empty, so a
new panel country cannot pick a design by accident.

### Never make the JSON a Make target

The nine Makefiles used to carry:

```make
panel_ids.json updated_ids.json: panel_ids.py      # DO NOT REINTRODUCE
	python panel_ids.py
```

This regenerates the crosswalk whenever `panel_ids.py` is the newer file -- and
**on a pip install, which of the two is newer is decided by the millisecond the
wheel was unpacked.** Measured on the real 0.13.0 wheel: the zip stores `.json`
before `.py` alphabetically, and 5 of the 9 countries straddled a filesystem
tick and landed with the script ~1 ms ahead. The recipe then ran with cwd inside
`site-packages`, and the script wrote a bare relative path, so on a JupyterHub
or any root-owned install it died with `PermissionError` three layers inside a
`make` subprocess.

The blast radius was every table, not just `panel_ids`:
`Country._finalize_result` calls `id_walk(df, self.updated_ids)` on every read
(`country.py:3107`), and Uganda additionally had
`$(parquet) $(var): panel_ids.json`.

Two rules follow, both pinned by `tests/test_panel_ids_persistence.py`:

1. **No rule may have `panel_ids.json` or `updated_ids.json` on its left-hand
   side.** Keeping them as *prerequisites* is fine and correct -- make just
   checks the file is there and is not newer than what depends on it.
2. **`panel_ids.py` must write relative to `Path(__file__).parent`**, never a
   bare relative path, which resolves against whatever cwd the caller had.

`make clean` must not delete them either: with no rule to remake them, a country
would be unbuildable until `git checkout`.


## Detective work

### Step 1: Determine panel design

Check the World Bank catalog for each wave (`Documentation/SOURCE.org` → catalog URL):
- Is this wave part of a panel?
- What previous wave does it follow?
- Is it a full panel or a subsample (e.g., Malawi IHPS vs IHS)?
- Was a new sample drawn (e.g., Ethiopia W4)?

### Step 2: Find cover sheet / linkage file

The household ID linkage is typically in:
- **Section A / cover sheet**: `hh_mod_a_filt.dta`, `GSEC1.dta`, `HH_SEC_A.dta`, `sect_cover_hh_wN.dta`
- **Tracking files**: `HHTrack.dta` (Nigeria)
- **Section 0**: `s00_me_{country}{year}.dta` (EHCVM countries)

Pull and inspect: look for both a current-wave ID and a previous-wave ID variable.

### Step 3: Verify ID construction consistency

For composite ID countries (grappe+menage), check that the ID is constructed the same way in all features. Compare with existing `.py` scripts in the wave directory.

### Step 4: Cross-reference with World Bank harmonised panel

The World Bank published Stata code for panel merging across all LSMS-ISA countries:
- GitHub: `lsms-worldbank/LSMS-ISA-harmonised-dataset-on-agricultural-productivity-and-welfare`
- The `Append_{COUNTRY}.do` files contain the panel merge logic
- Saved locally at `/var/tmp/lsms-isa-harmonised/reproduction/Reproduction_v2/Code/Cleaning_code/`

**Treat this code as reference for the logic, not as gospel.** It's a "huge ungainly Stata mess" (user's words) but the ID linkage decisions are useful to verify against.

## Verification

```python
from lsms_library.diagnostics import check_panel_consistency
import lsms_library as ll

c = ll.Country('{Country}')
report = check_panel_consistency(c)
report.summarize()
assert report.ok
```

`check_panel_consistency` runs 8 checks grouped in three tiers. Every
check uses `household_roster` as the spine — the obsolete
`other_features` code path has been removed.

### Existence

| Check                 | What it inspects                                               |
|-----------------------|----------------------------------------------------------------|
| `has_panel_ids`       | `Country(X).panel_ids` is non-None and non-empty.              |
| `has_updated_ids`     | `Country(X).updated_ids` is non-None and non-empty.            |

### Structural consistency

| Check                       | What it inspects                                                                                                                                                                                                              |
|-----------------------------|-------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| `updated_ids_cover_waves`   | Every follow-up wave has a non-empty mapping. Disjoint-panel-aware: infers baselines from the `panel_ids` chain structure so Niger's ECVMA + EHCVM (two baselines: 2011-12 and 2018-19) both report as covered.               |
| `ids_self_consistent`       | Flags orphaned self-referential (`k == v`) mappings or null values. Cross-references `panel_ids`: a self-ref backed by a `(wave, id) → (prev_wave, id)` chain entry is legitimate (common in EHCVM countries where the ID construction is identity across waves). |
| `panel_ids_targets_exist`   | **Every `panel_ids` chain endpoint must exist in `household_roster` after canonicalisation.** Walks both endpoints through `updated_ids` and verifies the canonical ID appears in the spine. This is the check that catches Niger-style construction bugs where the script built current IDs that didn't match the roster's actual ID form. |

### Runtime correctness

| Check                       | What it inspects                                                                                                                                                                                                         |
|-----------------------------|--------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| `attrition_monotonic`       | For each chain in `panel_ids` (one per program in a disjoint-panel country), consecutive-wave overlap on `household_roster` should be non-zero. Also flags off-diagonal counts that exceed the source wave's HH count.   |
| `ids_applied_consistently`  | For each follow-up wave, checks that the spine's IDs are in the canonical post-`id_walk` form (values of `updated_ids[wave]`), not the pre-update raw form (keys). 10% tolerance for minor mismatches.                   |
| `id_walk_idempotent`        | Re-applies `id_walk` to the spine and asserts no duplicate `(i, t)` tuples appear. Catches two bug classes: (1) the `attrs['id_converted']` preservation bug (see Burkina Faso commit `4db41a27`); (2) transitive-chain collisions in `updated_ids` where a pre-walk ID happens to collide with another household's canonical ID (Niger's `'10002' → '1002' → '102'` case). |

### Interpreting the output

- **`ok: True`** means every check passed or merely warned — the panel
  is usable.
- **A warning** is worth investigating but does not block use.
- **A failure** usually means the `panel_ids` construction is wrong
  and needs the script/YAML revised — `Country(X).panel_ids` will
  still return a dict, but downstream `panel_attrition` and
  cross-wave joins will silently give wrong answers.

### Common false-positive-turned-real

`panel_ids_targets_exist` at 40% miss rate on a first run is almost
always a sign that the script built pre-walk IDs that don't match the
roster's construction convention. Look at the sample IDs in the
failure message and compare them against
`Country(X).household_roster()`'s index for the named wave.

`id_walk_idempotent` catching "disappeared" rows usually means the
`updated_ids` dict contains a transitive chain `A → B → C` where `B`
is both a key and a value. Resolve the chain in the script before
writing `updated_ids.json`, or skip any entry whose `prev_i` appears
as another household's `cur_i` in the same wave.

## Common pitfalls

- **Mixing survey programs**: ECVMA ≠ EHCVM, IHS ≠ IHPS, GHS ≠ NLSS. Check the catalog.
- **Composite ID padding**: `str(1) + str(5)` = `"15"` but `str(1) + str(05)` = `"15"` too — zero-padding matters for matching.
- **Extension/split-off handling**: Split-off households need distinct IDs (e.g., append `_1`), not the same ID as the parent.
- **Cross-sectional waves in panel countries**: Some waves are cross-sectional expansions alongside the panel subsample. Only the panel subsample has linkage.
- **data_scheme.yml gate**: `panel_ids` must be listed in `data_scheme.yml` for the library to load it. Without it, `Country.panel_ids` returns `None` silently.
