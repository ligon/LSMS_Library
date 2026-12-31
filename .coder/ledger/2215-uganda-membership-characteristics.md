# Prior-Art Ledger — GH #2215 (`household_characteristics` Residence vs. Explicit Membership vs. Blank-Age Filtering)

> Per-task ledger. Inherits the repo §0 baseline in `STANDING.md`, `CLAUDE.md`,
> `lsms_library/data_info.yml`, `lsms_library/countries/Uganda/_/CONTENTS.org`,
> and `.coder/ledger/sweep-uganda-rulings-20261220.md`.
> Base commit: `ae1792a243f603ce9269a035233b84ca93b21297` (`development`).

**Search tier used:** ripgrep + git floor (GitNexus not used in headless worker).

## §1 Task, restated

Issue `#2215` (drafted as R10 in `.coder/ledger/sweep-uganda-rulings-20261220.md`)
documents that `transformations.roster_to_characteristics` keeps roster rows
passing the residence-duration filter (`MonthsSpent > 0`, `MonthsAway < 12`, or
`WeeksAway < 52`, plus the `Age < 1` infant exception and `ResidenceMissingCode`
for decoded refusals/DK) and then drops every row with missing `Sex` or `Age`.
Because roster instruments often skip the age question for departed members and
guests, the `Age` drop has been doing an explicit membership filter's work —
blocking the 2026-12-20 G5 ruling to count genuinely age-unknown members in
`log HSize`.

This pre-ruling diagnostic task performs two measurements without mutating any
runtime builder, country config, or cache hash:

1. **Part A — All-8-Wave `Uganda` (`2005-06`..`2019-20`) Empirical Census**:
   Align raw `GSEC2`/`gsec2` residential-status/membership fields (`h2q7` in
   `2009-10`..`2019-20`; Visit-1 `h2q3` omission and Visit-2 `h2q13`/`stillmbr`/
   `mbr2vst` in `2005-06`) onto `Country('Uganda').household_roster()` and
   `Country('Uganda').household_characteristics()`. Cross-tabulate residential
   status × `MonthsSpent` × `Age` (raw vs. served) × `Sex`, answer `#2215`'s
   unmeasured question (how many `Left permanently` and other non-members WITH
   a non-null `Age` currently pass `MonthsSpent > 0` and enter
   `household_characteristics()`), and compute exact per-wave household- and
   person-level counterfactual deltas.
2. **Part B — Source-Free Corpus `household_roster` Membership & Residence
   Schema Inventory**: Statically classify all 38 countries with
   `data_scheme.yml` (37 declaring `household_roster`, 118 declared waves) across
   `Departed`, `MonthsSpent`/`MonthsAway`/`WeeksAway`, `ResidenceMissingCode`,
   and count-everyone waves, plus documented upstream membership filters.

## §2 Existing machinery (this task's area)

| symbol | path:line | what it does | tested? | reuse / extend / new |
|--------|-----------|--------------|---------|----------------------|
| `roster_to_characteristics` | `lsms_library/transformations.py:745` | Collapses `household_roster` into age-sex brackets + `log HSize`; applies residence duration coalesce + infant `< 1` + `ResidenceMissingCode` + `dropna(subset=['sex', 'age'])`; does **not** directly check `Departed` | widely tested | reuse (read-only baseline; not edited) |
| `Country._ROSTER_DERIVED` | `lsms_library/country.py:12342` | Runtime derivation of `household_characteristics` from `household_roster` with `collect_unknown_ages` / `report_unknown_ages` | widely tested | reuse |
| `count_unknown_ages` / `UnknownAgeWarning` | `lsms_library/unknown_age_audit.py:85` | Counts roster rows passing the residence filter whose `Age` is NA (GH `#2023`); explicitly notes it cannot distinguish leavers from current members | `tests/test_gh2023_*` | reuse (reference benchmark) |
| `ug.GSEC2_FILES`, `ug.PEOPLE_LAST7DAYS_SOURCES` | `lsms_library/countries/Uganda/_/uganda.py:338,6570` | Per-wave Uganda `GSEC2`/`gsec2` filenames and raw `hhid`/`pid`/stated-age column specs | `tests/test_gh2183_uganda_people_last7days.py` | reuse |
| `format_id` | `lsms_library/transformations.py` | Canonical ID normalization for joining raw `GSEC2` onto `household_roster` | widely tested | reuse |
| `get_dataframe`, `countries_root` | `lsms_library/local_tools.py`, `lsms_library/paths.py` | Sanctioned L1/config IO (`STANDING.md §4`) | widely tested | reuse |
| `_household_membership_characteristics_audit` | `lsms_library/_household_membership_characteristics_audit.py` | Unimported read-only diagnostic helpers: counterfactual membership/age-unknown prototype, 8-wave Uganda census, source-free corpus schema inventory | `tests/test_gh2215_uganda_membership_characteristics.py` | new (pure diagnostic module; unimported by runtime builders so no build closure folds it in) |

## §3 Definitions & conventions in force

- **Canonical `household_roster` columns (`lsms_library/data_info.yml:826-912`)**:
  - `MonthsSpent` (optional `Float64`, 0–12 months lived in household).
  - `Departed` (optional `boolean`, GH `#1565`, ruling 2026-12-01): `True` for a
    panel leaver served as a flagged row rather than dropped; `False` for other
    rows in a flagging round; `NA` elsewhere. Currently served by
    `Guinea-Bissau 2021-22` (341 leavers) and `Burkina_Faso 2021-22` (4,161).
    Since GH #1738, also `Benin 2021-22` (6,138) and `Senegal 2021-22` (15,202).
    Crucially, `data_info.yml:891` notes *"A leaver's MonthsSpent is NA, so
    household_characteristics and household size do not count them"* —
    `roster_to_characteristics` does **not** currently read `Departed` directly!
  - `ResidenceMissingCode` (optional `boolean`, GH `#1983`, ruling 2026-12-18):
    `True` where a residence answer was a decoded refusal/DK missing code (keeps
    the row in `household_characteristics`); served by `Serbia and Montenegro
    2002` (`mesecpri`, 99 people; tier-A `role: decode` also declared on `2003`).
- **Uganda `GSEC2` residential status (`h2q7`, `2009-10`..`2019-20`)**:
  - Current usual/regular household members (`1..4`): `1` Usual member present,
    `2` Usual member absent, `3` Regular member present, `4` Regular member absent.
  - Explicit non-members (`5, 6, 7, 10`): `5` Guest, `6` Usual member who left
    more than 6 months ago, `7` Left permanently, `10` Deceased (`2010-11` and
    `2015-16`; in `2018-19` all 39 deceased members carry `h2q7 == NA` and
    `h2q6 == 10` `"Members that left - Deceased"`).
- **Uganda `2005-06` baseline (`UNHS.2005-06.Household.Questionnaire.FINAL.pdf`, p. 3)**:
  - Section 2 Col 3 (`h2q3`) asked the same 1–7 residential-status question with
    the instruction *"For codes 5–7 end interview at column 7"* and *"For codes
    1–4 in column 3"* for DOB/Age (`h2q8a–c`, `h2q9`). UBOS omitted `h2q3` and
    dropped codes 5–7 from the released `2005-06/Data/GSEC2.dta` (0 blank ages
    across all 16,759 rows). `h2q7` in `2005-06` is instead the reason for
    staying <12 months (what `h2q6` is from `2009-10` onward).
  - Visit-2 follow-up columns `h2q13` (`stillmbr`: `1=Yes` 14,488, `0=No` 621,
    `NA` 1,650) and `mbr2vst` (`1=Still member` 16,138, `2=Left but socio at
    1st visit` 270, `3=Left but socio at 2nd visit` 351) record 621 Visit-2
    leavers (614 passing `h2q6 > 0` or `Age < 1`).
- **Uganda `CONTENTS.org` prior rulings**:
  - `Uganda/_/CONTENTS.org:9860-9913` (GH `#2068`, U14, 2026-12-20): `2011-12`
    stated age `99` with no birth year (108 rows; 93 `Left permanently`, 8
    `Guest`, 5 `Left 6 months ago`, 2 `Present`) served `Age = NA` under
    `Uganda::household_roster::age-99-unknown`, moving 35 people across 28
    households out of `household_characteristics`.
  - `Uganda/_/CONTENTS.org:9965-10003` (GH `#2068`, U14 household-size stop,
    2026-12-20): Documents `2011-12` blank-age breakdown (`3,320` total; `1,297`
    passing `h2q5 > 0`, of which `1,165` Left permanently, `81` Guest, `49` Left
    6 months ago, `1` Present, `1` NA). **Subtle precision note**: the table
    label in `CONTENTS.org:9984` says *"lived here 1-11 months (`h2q5`)"*,
    whereas `1,297` is actually `h2q5 > 0` (`1,248` with `h2q5` in `1..11` plus
    `49` with `h2q5 == 12`: `47` Left permanently, `1` Guest, `1` NA).
  - `Uganda/_/CONTENTS.org:10786-10820` (2026-12-23): Ruling 31(a) (`infant_age`)
    and `Uganda::household_roster::age-joined-after-interview` reduced `2013-14`
    served blank-age rows from `35` to `4` (the 4 with unusable birth years) and
    `2011-12` by `1` baby.

## §4 Invariants & assumptions

- **No build path reaches the module** (static): no existing `lsms_library/`
  builder, country config, `data_scheme.yml`, `data_info.yml`, or
  `CONTENTS.org` is modified; the audit module is unimported by all production
  modules and absent from all `_BUILD_TRANSFORMS` closures. The hash test
  repeats one tree's hashes; it compares no two revisions.
- **Baseline parity**: in all 8 Uganda waves the diagnostic's replicated
  residence + non-null `Age`/`Sex` filter gives every household the size
  `Country('Uganda').household_characteristics()` serves (`24,364` households,
  `134,193` persons). Until 2026-12-31 only the two totals were compared.
- **Status rows add up** (corrected 2026-12-31). A missing `h2q7` used to be
  lost: pandas turned the `None` key into NaN, which matches nothing. It is now
  one group (`2,959` rows in `2018-19`), and the audit raises unless the status
  rows sum to the wave.
- **Headline empirical findings (Uganda all 8 waves)**:
  1. **GH `#2215`'s unmeasured leak is large and concentrated in `2010-11` and
     `2011-12`**: Across `2009-10`..`2019-20`, **`2,139`** `Left permanently`
     rows (`1,303` in `2010-11`, `836` in `2011-12`) carry a non-null served
     `Age`, pass `MonthsSpent > 0`, and are **currently admitted into
     `Country('Uganda').household_characteristics()`**. Including `Guest` (`325`:
     `168` + `157`), `Usual member left >6 months ago` (`142`: `3` + `73` +
     `66`), and `Deceased` (`68` in `2010-11`), **`2,674` explicit non-members**
     are currently counted in Uganda's served `household_characteristics()`!
     (Mean `HSize` under the strict rule against today's: `6.27 -> 5.67` in
     `2010-11`, `6.05 -> 5.67` in `2011-12`. This is a difference between two
     rules: the strict rule also counts unknown ages and changes which
     households are in the mean.) "Pass `MonthsSpent > 0`" here and below
     includes the infant exception (`Age < 1` with zero months).
  2. **Reconciliation of `2011-12` `1,439` and `1,297` -> `1,256`**:
     - `Left permanently` (`4,359` rows) has `1,532` raw `h2q8` non-null; minus
       U14's `93` age-99-no-year rows = **`1,439`** (exact `#2215` figure).
       Another `136` have a blank `h2q8` and a served `Age` (`age_handler` can
       use the date of birth, `h2q9a-c`; this audit does not test the origin),
       yielding `1,575` with served `Age` — of which **`836`** pass `MonthsSpent > 0` and enter
       `household_characteristics()` today!
     - Raw `h2q8` blank with `h2q5 > 0` is **`1,297`** (`1,165` Left permanently,
       `81` Guest, `49` Left 6 months ago, `1` Present, `1` NA); minus `76` rows
       whose served `Age` is present + `35` U14 age-99
       rows = **`1,256`** (exact `unknown_age_members` count today).
  3. **Genuinely age-unknown current members are tiny**: Across all 8 Uganda
     waves combined, only **`19`** current members (`h2q7` in `1..4`) passing
     `MonthsSpent > 0` have blank served `Age` (`2009-10`: `8`, `2010-11`: `5`,
     `2011-12`: `2`, `2013-14`: `4`, all other waves: `0`).
  4. **`2018-19` `h2q7 == NA` deceased trap**: All `39` rows coded
     `h2q6 == 10` (`Members that left - Deceased`) in `2018-19` have `h2q7 == NA`,
     and `13` of them have `h2q5 > 0` (the audit reads `h2q6` for this since
     2026-12-31; before, it only saw the 13 move). They are the only people of
     that wave with no `h2q7` and positive months. An exclusion list `{5, 6, 7, 10}` without
     requiring `h2q7 in {1..4}` (or checking `h2q6 == 10`) would admit those 13
     deceased people into `HSize` once blank-age members are counted.
  5. **Corpus-wide schema inventory (38 countries with `data_scheme.yml`; 37
     registering `household_roster`, of which 36 supply the 118 declared waves
     (Nepal's data are pending), 27 undeclared waves;
     `Panama` declares no roster)**:
     - `Departed` served: **4 waves / 4 countries** (`Benin`, `Burkina_Faso`,
       `Guinea-Bissau` and `Senegal`, all 2021-22; 2 before GH #1738), both alongside `MonthsSpent` (with `MonthsSpent`
       withheld to `NA` on departed rows).
     - `MonthsSpent`: **34 waves / 14 countries** (including the 4 `Departed`
       waves).
     - `MonthsAway`: **40 waves / 11 countries**.
     - `WeeksAway`: **3 waves / 2 countries** (`Cambodia 2019-20`, `Ethiopia
       2018-19`, `2021-22`).
     - `Count-everyone` (no duration column and no `Departed` detected in config
       or scripts; says nothing about the questionnaire): **41 waves
       / 12 countries** (`Armenia`, `Azerbaijan`, `CotedIvoire` 1985–89,
       `EthiopiaRHS`, `GhanaAHIES`, `Guatemala`, `Guyana`, `Kosovo`, `Mali
       2021-22`, `Nigeria` all 10 waves, `South Africa`, `Timor-Leste`).
     - `ResidenceMissingCode` tier-A `role: decode` rule: **2 waves / 1 country**
       (`Serbia and Montenegro` `2002`, `2003` on `mesecpri`).

## §5 Reuse decision

| quantity | decision (reuse / extend / new) | reason |
|----------|--------------------------------|--------|
| Per-wave Uganda `GSEC2` files & raw ID/age columns | reuse `ug.GSEC2_FILES`, `ug.PEOPLE_LAST7DAYS_SOURCES` | Single source of truth in `Uganda/_/uganda.py` |
| Baseline `household_characteristics` & residence filter | reuse `Country('Uganda').household_characteristics()`, `roster_to_characteristics` | Household sizes match the served table in all 8 waves |
| Sanctioned L1 & config IO | reuse `get_dataframe`, `countries_root`, `Wave.sources.uses()` | `STANDING.md §4` invariant |
| Pre-ruling diagnostic census + counterfactual prototype + static corpus scanner | new (`lsms_library/_household_membership_characteristics_audit.py`) | Read-only audit module unimported by any builder |

## §6 Open questions for the human (ruling inputs for GH #2215)

1. **Framework `Departed` enforcement in `roster_to_characteristics`**:
   `roster_to_characteristics` currently does NOT check `Departed == True`
   directly (relying on `MonthsSpent = NA` in `Burkina_Faso`/`Guinea-Bissau`).
   Should `roster_to_characteristics` explicitly exclude `Departed == True`
   *regardless* of `MonthsSpent` (and on count-everyone waves like `Nigeria`)?
   Recommendation: **Yes** — explicit `Departed.eq(True)` exclusion is the
   cleanest cross-country contract once countries wire `Departed`.
2. **Uganda `h2q7` membership policy (`2009-10`..`2019-20`)**:
   - Should `Uganda`'s `household_roster` expose `Departed` (or a membership
     flag) from `h2q7` (keeping all rows on `household_roster`, matching GH
     `#1565`'s `Burkina_Faso`/`Guinea-Bissau` precedent), and exclude `Guest`
     (`5`), `Left >6 months ago` (`6`), `Left permanently` (`7`), `Deceased`
     (`10`, plus `2018-19`'s 39 `h2q6 == 10` deceased rows with `h2q7 == NA`)
     from `household_characteristics()`?
   - How should the 15 residual `h2q7 == NA` / `0` rows with `MonthsSpent > 0`
     (`2009-10`: 4, `2010-11`: 10, `2011-12`: 1 `h2q7==0` Head + 1 `h2q7==NA`
     with `h2q5==12`, all carrying real ages/months) be treated? Keeping
     non-deceased `h2q7 in {1..4}` OR excluding `{5, 6, 7, 10}` + `2018-19`
     `h2q6 == 10` avoids dropping those 15–16 apparently live members.
   - Note that in `2010-11` (`2` households) and `2011-12` (`1` household under
     strict `1..4`), every row passing `MonthsSpent > 0` is a non-member, so
     those 2–3 households leave `household_characteristics()`.
3. **Uganda `2005-06` Visit-1 vs. Visit-2 membership (`stillmbr` / `mbr2vst`)**:
   `2005-06` already dropped Visit-1 codes 5–7 before release (`0` blank ages).
   Should `2005-06` keep Visit-1 membership (`0` rows moved, consistent with
   `h2q6` being a Visit-1 question), or exclude the `614` Visit-2 leavers
   (`mbr2vst in {2, 3}`, affecting `382` households and dropping `15`)?
4. **Counting age-unknown current members in `HSize` / `log HSize`**:
   Once explicit membership filtering is wired on the affected countries
   (especially `Uganda` `h2q7`, `Nigeria` `s1q4`/`s1q4a`/`s1q14`, `Peru 1994`
   `b09`), counting genuinely age-unknown current members adds only **19**
   people across all 8 Uganda waves (`+8` in `2009-10`, `+5` in `2010-11`, `+2`
   in `2011-12`, `+4` in `2013-14`, `0` elsewhere) — confirming the G5
   recommendation to fix membership first and then count age-unknown members.

---
### Phase 3 — verification

- `lsms_library/_household_membership_characteristics_audit.py` — `OK (anchored on §2, §4, §5)`:
  Pure read-only diagnostic module using only sanctioned IO (`Country`,
  `get_dataframe`, `countries_root`, `Wave.sources.uses()`), unimported by any
  runtime builder and absent from all `_BUILD_TRANSFORMS` closures.
- `tests/test_gh2215_uganda_membership_characteristics.py` — `OK (anchored on §3, §4)`:
  Offline synthetic counterfactual tests, source-free 38-country static schema
  inventory test, static reachability checks, and `@pytest.mark.requires_s3` held-data 8-wave Uganda census pins
  (zero hardcoded 64-hex hashes, zero undeclared runtime skips, zero real
  household IDs).
