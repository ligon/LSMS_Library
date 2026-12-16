---
name: shocks
description: Use this skill to add the shocks feature to an LSMS-ISA country. This skill should be used when a user wants to add household shock data (natural disasters, economic shocks, coping strategies) to a country that doesn't yet have a shocks table. Requires the add-feature skill for general workflow.
---

# Add Shocks Feature to LSMS Country

This skill provides domain-specific guidance for adding the `shocks` table to an LSMS-ISA country. Use in conjunction with the general `add-feature` skill.

## Target schema

```yaml
shocks:
    index: (t, i, Shock)
    AffectedIncome: bool
    AffectedAssets: bool
    AffectedProduction: bool
    AffectedConsumption: bool
    AffectedFoodStock: bool  # where asked
    HowCoped0: str
    HowCoped1: str
    HowCoped2: str
    Experienced: bool  # optional canonical; where the source has an occurrence question
    Rank: int          # optional canonical; where the source ranks the shocks
```

- **Index:** household (`i`) × wave (`t`) × shock type (`Shock`)
- **Effect columns:** nullable boolean — did the shock affect income/assets/production/food purchases/food stocks?
- **Coping columns:** categorical — up to 3 coping strategies per shock
- **Occurrence and rank (ruling 2026-12-01, GH #1834):** where the instrument
  asks an occurrence question of every listed shock, ranks up to three and asks
  the follow-ups only of the ranked ones (Tanzania Section R, Malawi Module U /
  AB), serve every experienced shock as a row. `Experienced` is the occurrence
  answer as recorded; `Rank` is 1-3, NA where unranked. A row is served when
  the answer is Yes, or when the release carries a rank or follow-up answer
  whatever the answer says (then `Experienced` is False). A No answer with no
  rank and no follow-up is not a row. Do NOT relax the finalizer's all-null
  drop and do NOT drop the flag: on an unranked row it is the row's only
  content. See `lsms_library/data_info.yml`, the rule in
  `Tanzania/_/tanzania_shocks.py` and `Malawi/_/malawi_shocks.py`, and the
  country `_/mapping.py` that exposes it as the `shocks` hook. Do not add it to
  `tanzania.py` or `malawi.py`: tests pin those modules (GH #905 digest,
  GH #1190 AST baseline).
- **One membership rule for every country (ruling 2026-12-10, GH #1917):** a
  row is served when the answer is Yes, or when ANY follow-up asked only of
  experienced shocks is recorded (timing, duration, effects, coping, rank),
  whatever the answer says, and whether the table serves that follow-up or
  not (ruling 2026-12-11, item 4). Read an unserved follow-up as membership
  evidence only (a `_fu_<var>` or `_followup_<var>` column the rule counts and
  drops before serving). Check raw values before recoding. Ignore blank
  strings. Count zeros, False and release fillers, including Malawi
  2004-05 `ab03=9`. A write-in naming the shock supplies no follow-up.
  A write-in specifying a follow-up counts (confirmed in GH #1957). Served
  today, each with its rule in `<Country>/_/<country>_shocks.py`: Uganda
  (`Experienced`; no shock is ranked), Nigeria, Ethiopia, Niger, Burkina Faso,
  Mali, Tanzania and Malawi (`Experienced`, and `Rank` where it is asked: not in
  EHCVM 2021-22 or Nigeria 2023-24). Nigeria 2010-11 ships its one rank
  question as three columns: `Rank` is served where they hold one distinct
  labelled value and withheld otherwise, the withheld rows keyed
  `Nigeria::shocks::w1-rank-withheld` (ruling 2026-12-11, item 3).
  `Year`, `Month` and `Duration` (as reported) are optional canonical columns
  where the instrument asks them: Uganda all three (2009-10 to 2011-12 ask no
  year, so their `Year` is ESTIMATED and keyed `Uganda::shocks::year-inferred`,
  5,496 rows); Niger, Burkina Faso and Mali 2021-22 `Year` and `Month`;
  Malawi 2019-20 / 2024-25 and Tanzania UPD rounds 1-3 `Year` and `Month`;
  Nigeria 2023-24 `Year`. A grid of one occurrence flag per calendar year is
  `Years`, a comma-joined string (Albania 2012; Nigeria 2010-11 to 2018-19,
  ruling 2026-12-11, item 2), never `Year`. `Onset` is Uganda's alone. See the
  `shocks` notes in `lsms_library/data_info.yml`.
- **Reported date components (GH #1957).** Keep the survey's label rules
  and nonanswer codes. Use `lsms_library.shock_events.shock_component`
  for numeric range checks. Count an impossible component and serve it
  as NA, preserving its valid sibling. Keep early calendar years. Count
  them only against a recall window sourced to the questionnaire. For
  repeated event rows, check agreement and count after collapsing copies.
  Stamp the date reports on script outputs and check the requested waves
  on cold and cached calls.

**Maintainer ruling, 2026-11-06:** follow Ethiopia's two-column model.
`AffectedConsumption` means the qualitative effect on **food purchases**;
`AffectedFoodStock` means the effect on **food stocks**. Neither measures actual
consumption. Preserve the source's separate answers and missingness. Increase
and decrease both remain True under the existing effect mapping. A country
without a stock question does not acquire a fabricated stock response.

Reference: Uganda's shocks implementation in `lsms_library/countries/Uganda/` (uses `.py` scripts with `!make`).

## Finding the shocks module

**The module letter for shocks varies by country and even by wave within a country.** Do NOT assume it is always the same letter.

| Country | Module | File pattern | Notes |
|---------|--------|-------------|-------|
| Uganda | Section 16 | `GSEC16.dta` | |
| Malawi 2010+ | Module U | `hh_mod_u.dta` / `HH_MOD_U.dta` | |
| Malawi 2004-05 | Module AB | `sec_ab.dta` | Earlier survey instrument |
| Tanzania | Section R | `HH_SEC_R.dta` / `hh_sec_r.dta`; UPD `upd4_hh_r.dta` (2008-15) | |
| Ethiopia 2011-12 to 2015-16 (W1-W3) | Module 8 | `sect8_hh_w1/w2/w3.dta` | |
| Ethiopia 2018-19, 2021-22 (W4-W5) | Section 9 | `sect9_hh_w4.dta` / `sect9_hh_w5.dta` | |

**Always verify** by checking the World Bank data dictionary for the specific catalog number. Each wave's `Documentation/SOURCE.org` has the catalog URL — append `/data-dictionary` to browse modules online.

## Variable mapping patterns

### Standard pattern (Malawi 2010+, most countries)

Most LSMS-ISA shocks modules follow this structure:

| Target | Typical variable | Description |
|--------|-----------------|-------------|
| Shock (index) | `hh_u0a` | Shock type (categorical) |
| Experienced | `hh_u01` | Whether experienced (Yes/No); selects rows in the country hook |
| Rank | `hh_u02` | Rank among the three most significant (1-3) |
| AffectedIncome | `hh_u03a` | Effect on income |
| AffectedAssets | `hh_u03b` | Effect on assets |
| AffectedProduction | `hh_u03c` | Effect on food production |
| AffectedFoodStock | `hh_u03d` | Effect on food stock |
| AffectedConsumption | `hh_u03e` | Effect on food purchases |
| HowCoped0 | `hh_u04a` | First coping strategy |
| HowCoped1 | `hh_u04b` | Second coping strategy |
| HowCoped2 | `hh_u04c` | Third coping strategy |

The effect variables typically have three values that must be mapped to boolean:

```yaml
AffectedIncome:
    - hh_u03a
    - mapping:
        Decrease: True
        DECREASE: True
        Did not change: False
        Did Not Change: False
        DID NOT CHANGE: False
        Increase: True
        INCREASE: True
```

**Include all capitalization variants** — they differ across waves even within the same country.

### Combined-effect pattern (older survey instruments)

Some earlier surveys (e.g., Malawi 2004-05) combine income and asset effects into a single variable:

| Value | AffectedIncome | AffectedAssets |
|-------|---------------|---------------|
| "Income loss" | True | False |
| "Asset loss" | False | True |
| "Loss of both" | True | True |

Handle by referencing the same source column twice with different mappings:

```yaml
AffectedIncome:
    - ab04
    - mapping:
        Income loss: True
        Asset loss: False
        Loss of both: True
AffectedAssets:
    - ab04
    - mapping:
        Income loss: False
        Asset loss: True
        Loss of both: True
```

Columns not available in the older instrument (e.g., `AffectedProduction`, `AffectedConsumption`) will naturally be NaN — this is expected and correct.

### Uganda pattern (derived fields)

Uganda's shocks script computes additional derived columns not typically available from raw data:
- `Year` — shock year, derived from onset month and interview date
- `Onset` — months between shock start and interview
- `Duration` — from raw data

These require complex date arithmetic and joins with interview date files. When adding shocks to a new country, start with the core columns (effects + coping) and add derived timing fields later if the raw data supports it.

## Harmonizing shock type labels with categorical_mapping.org

Shock type labels vary across waves within a country and across countries. Use `categorical_mapping.org` to harmonize the `Shock` index values to canonical labels. This is the same mechanism used for food item names.

Create a `#+NAME: harmonize_shocks` table in `{Country}/_/categorical_mapping.org`:

```org
#+NAME: harmonize_shocks
| Preferred Label                | 2010-11                          | 2019-20                          |
|--------------------------------+----------------------------------+----------------------------------|
| Drought                        | Drought                          | Drought                          |
| Floods                         | Floods                           | Floods                           |
| High Food Prices               | Unusually High Prices for Food   | Unusually High Prices for Food   |
| Crop Pests or Disease          | Unusually High Level of Crop ... | Unusually High Level of Crop ... |
```

Reference from `data_info.yml`:
```yaml
shocks:
    file: HH_MOD_U.dta
    idxvars:
        i: case_id
        Shock:
            - hh_u0a
            - mappings: ['harmonize_shocks', 'Original Label', 'Preferred Label']
```

This is especially valuable for:
- Cross-country comparisons where the same shock has different labels
- French/English label harmonization (e.g., "Sécheresse" → "Drought")
- Aggregating fine-grained shock categories to broader ones

The inline `mapping:` dict (Decrease→True) is still the right tool for the boolean effect columns, since that's a value transform rather than label harmonization.

## Typical shock types across countries

Shock type labels vary but cluster around these categories:
- **Agricultural:** Drought, floods, crop pests/disease, livestock disease, irregular rains
- **Economic:** High food prices, high input prices, low crop prices, business failure
- **Health:** Illness/accident of household member, death of income earner
- **Crime/conflict:** Theft, conflict/violence
- **Other:** Dwelling damage, household breakup, loss of employment, end of aid/remittances

## Worked example: Malawi

Malawi has 5 waves. The shocks module changes between the first and subsequent waves:

| Wave | File | i | Shock | Effects | Coping |
|------|------|---|-------|---------|--------|
| 2004-05 | `sec_ab.dta` | `case_id` | `ab02` | `ab04` (combined) | `ab07a/b/c` |
| 2010-11 | `Full_Sample/Household/hh_mod_u.dta` | `case_id` | `hh_u0a` | `hh_u03a-e` (stock d, purchases e) | `hh_u04a/b/c` |
| 2013-14 | `HH_MOD_U_13.dta` | `y2_hhid` | `hh_u0a` | `hh_u03a-e` | `hh_u04a/b/c` |
| 2016-17 | `Cross_Sectional/hh_mod_u.dta` | `case_id` | `hh_u0a` | `hh_u03a-e` | `hh_u04a/b/c` |
| 2019-20 | `Cross_Sectional/HH_MOD_U.dta` | `case_id` | `hh_u0a` | `hh_u03a-e` | `hh_u04a/b/c` |

### Reviewing agent output

When agents add shocks to multiple countries, watch for:
- Repeated inline `mapping:` dicts for Decrease/Increase→boolean across waves — these can be consolidated into a `categorical_mapping.org` table once the idxvars bug is fixed
- Shock type labels that vary across waves (capitalization, truncation, typos) — prime candidates for a `harmonize_shocks` table in `categorical_mapping.org`
- French/English label mixing in West African countries (Niger, Mali, Burkina Faso) — a harmonization table can map both to canonical English labels for cross-country analysis

Key lessons from this implementation:
1. The 2004-05 wave uses a completely different module (AB vs U) and variable structure
2. Household ID changes: `case_id` in most waves, `y2_hhid` in 2013-14
3. File paths change: flat in early waves, `Cross_Sectional/` subdirectory in later waves
4. Every wave is a `data_info.yml` block, plus ONE country-level `df_edit`
   hook, `shocks` in `Malawi/_/mapping.py` (rule in `malawi_shocks.py`),
   that applies the occurrence rule and maps the rank labels (2024-25's own
   hook calls it after its IHS6/IHPS checks)
5. The raw data includes rows for all possible shock types per household
   (experienced or not). Rows where the shock was not experienced, AND
   experienced rows that were not ranked, have NaN effect values; only the
   occurrence answer tells them apart (GH #1834)
6. Malawi's occurrence windows differ. The forms specify five years in
   2004-05, twelve months in 2010-11 to 2016-17, three years in 2019-20
   and five years in 2024-25. The last export label says three years.
   See IHS6 Module U, page 85.

## EHCVM Cope1-26 binary → HowCoped0-2 text conversion

EHCVM surveys (Benin, Togo, Guinea-Bissau, Senegal, Burkina Faso, Mali, Niger) store coping strategies as **26 binary indicator columns** (`s14q05__1` through `s14q05__26`) rather than the 3 text labels (HowCoped0/1/2) used by other LSMS-ISA countries.

**This cannot be handled by YAML alone.** A formatting function `shocks(df)` is required in the wave's Python file (e.g., `2018-19.py`) to:
1. Iterate over Cope1-Cope26 columns for each row
2. Collect the first 3 strategies where the value is ≥ 1
3. Map strategy numbers to French text labels via a `COPING_LABELS` dict
4. Assign to HowCoped0, HowCoped1, HowCoped2 columns
5. Drop the original Cope columns

Reference implementations: `Senegal/2018-19/_/2018-19.py`, `Benin/2018-19/_/2018-19.py`, `Togo/2018/_/2018.py`, `Burkina_Faso/2018-19/_/2018-19.py`.

The `data_info.yml` declares all 26 Cope columns as myvars; the formatting function transforms them post-extraction. The `data_scheme.yml` declares only `HowCoped0/1/2: str` (not the 26 Cope columns).

**EHCVM effect columns:** do not infer their meaning from the `.dta` letters
alone. In the six-column layout, d is livestock, e is food stock and f is food
purchases. Some 2018-19 releases have five columns in vague 1 (d stock, e
purchases, f blank) and six in vague 2. Reuse the existing wave hooks and their
layout-refusal tests; choose both food fields per row and preserve the existing
French/Portuguese response maps. See the country's `CONTENTS.org` and
`tests/test_gh1556_ehcvm_shocks_2018_layout.py`. Rebuild only the affected table
in a private data root when verifying changed source mappings.
