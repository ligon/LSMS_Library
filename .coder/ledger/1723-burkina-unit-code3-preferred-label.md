# Prior-Art Ledger — GH #1723 Burkina Faso crop unit code 3: one served spelling

> Per-task ledger. Inherits `STANDING.md`; cites it, `CLAUDE.md`,
> `lsms_library/data_info.yml`, `Burkina_Faso/_/CONTENTS.org` and the earlier
> `1723-burkina-crop-display-aliases.md` (the crop half of the same issue).
> Base `3364ad4128bf18f53dff1d4d633460d6f8a856e8` (development).

**Search tier used:** ripgrep + git (floor). GitNexus was not used.

## §1 Task, restated

Ruling @ligon 2026-12-01 on GH #1723: Section 16 crop unit code 3 is spelled
`Plat yorouba` (2018-19, `s16cq12b`/`s16cq16b`), `Plat Yoruba` (2021-22 harvest
`s16cq16b`) and `Yorouba` (2021-22 dispositions `s16dq02b/03b/05b/13b`). Give it
one served spelling across waves through the `Preferred Label` of the relevant
`categorical_mapping` table ("This is a job for the 'Preferred' labels in
categorical_mapping"), not through an ad hoc display alias. Codes, quantities and
kilograms are unchanged; no mass rule. Measure the 2021-22 seed-to-harvest join
before and after; check the held 6224 v01 decodes code 3 to the strings above;
check the table edit moves only Burkina fingerprints.

## §2 Existing machinery (this task's area)

| symbol | path:line | what it does | tested? | reuse / extend / new |
|--------|-----------|--------------|---------|----------------------|
| Burkina `u` table | `Burkina_Faso/_/categorical_mapping.org:336-409` at base (`#+NAME: u`, `Original Label` -> `Preferred Label`) | the country's served unit vocabulary; additive merge with global `u.org` (`country.py` `_ADDITIVE_CATEGORICAL_TABLES`) | `tests/test_gh824_burkina_unit_sold.py`, `tests/test_gh1740_burkina_input_unit_labels.py` | **extend**: one row |
| read-time auto-apply | `lsms_library/country.py` `_apply_categorical_mappings` (a level/column named `u`) | maps the served `u` level on every Burkina table | CLAUDE.md "Automatic categorical mappings" | reuse |
| `ehcvm.served_unit_labels` | `lsms_library/ehcvm.py:464-482` | the same merged table at build time, so 2021-22 `u`, `Unit_sold` and the dispositions share one spelling | `tests/test_gh1454_served_unit_fingerprint.py` | reuse, untouched |
| `_unit_code_table` | `Burkina_Faso/2021-22/_/mapping.py:559-574` | one label per UML code, the harvest field's first: code 3 -> `Plat Yoruba` on every field, so `Yorouba` is never served by crop_production | `tests/test_burkina_faso_2021_crop_production.py:251-256` | reuse, untouched |
| 2018-19 `_crop_maps` / `_unit_labels` | `Burkina_Faso/2018-19/_/crop_production.py:41-62` | the same `u` table through the build cascade; `Plat yorouba` passes through unchanged | GH #824 tests | reuse, untouched |
| `CROP_DISPLAY_ALIASES` | `Burkina_Faso/2021-22/_/mapping.py:399-414` | the crop half of #1723 (display aliases bound to code) | crop-production tests | **not extended**: the ruling forbids an ad hoc alias for the unit |
| `Yorouba` row of `u` | `categorical_mapping.org:383` | food / input unit (ehcvm_units code 149; s16b card 18) | #1740 | **not touched**: Section 7 and 16B cards are separate (CONTENTS.org 2026-11-27) |

## §3 Definitions & conventions in force

- A `Preferred Label` gives one served spelling to source variants: `CLAUDE.md` §"Canonical Schema", "Automatic categorical mappings"; the merge rules, §"Categorical mappings resolve wave -> country -> global".
- The `u` table's Yoruba family spells the French `ou` and capitalises only the first letter: `Yorouba`, `Demi-Yorouba`, `Quart-Yorouba`, and it already folds `yoruba` -> `Yorouba`, `demi yoruba` -> `Demi-Yorouba` (`categorical_mapping.org:356,368,383,394,409`).
- Code 3 names a reporting category, not a calibrated plate: `Burkina_Faso/_/CONTENTS.org` "Section 16 unit code 3 names a reporting category" (2026-11-27).
- Splitting/editing a level's `.org` is a cache event for that level (`CLAUDE.md` fact 3).

## §4 Invariants & assumptions

- The row key is exact (`Plat Yoruba`), so it can fire only on that byte string. Burkina's food units (ehcvm_units codes, `u` keys) and the s16b input cards hold no `Plat Yoruba` (static: `categorical_mapping/ehcvm_units.org`, `_/s16b_2021_cards.org`); food_acquired and community_prices are outside the data grant and were not built.
- No `u_kg` row names either spelling (global `u.org` and Burkina have none), so no kilogram factor can move.
- 2021-22 crop_production never serves `Yorouba` (the harvest label wins in `_unit_code_table`), so the dispositions' spelling needs no row; adding `Yorouba -> Plat yorouba` would fold the food unit.
- `categorical_mapping.org` is a `corg:` input of every Burkina wave hash and every Burkina country hash; no other country reads it.
- `harvest_kg`'s `survey_median` layer pools by `(u, condition)` WITHIN a country-wave (`transformations.py` `harvest_kg_factors` docstring), so a shared spelling across waves cannot pool 2021-22's kilograms into 2018-19 (checked, Phase 3).
- Held labels (checked 2026-12-02 on the value-label cards): 2021-22 `s16c` (md5 `98820dee...`) `s16cq16b` 3 = `Plat Yoruba`; `s16d` (md5 `0e53576e...`) `s16dq02b/03b/05b/13b` 3 = `Yorouba`; 2018-19 `s16c` (md5 `1c34cab7...`) `s16cq12b`, `s16cq16b` 3 = `Plat yorouba`.

## §5 Reuse decision

| quantity | decision | reason |
|----------|----------|--------|
| served spelling of code 3 | **extend** the `u` table: `Plat Yoruba` -> `Plat yorouba` (+ the identity row `Plat yorouba`, which records the preferred spelling; output-neutral) | ruled mechanism; country-level table already applied at build (2021-22) and read time (all waves) |
| which spelling | 2018-19's `Plat yorouba` | ruling default, and the table's own convention spells the Yoruba family `ou` and folds `yoruba` to it; 2018-19 rows stay byte-identical |
| `Yorouba` | untouched | food/input unit; never reaches crop_production |

## §6 Open questions for the human

- None for the ruled spelling. A physical (kg) meaning of code 3 stays unruled.

---
### Phase 3 — verification (fill at task end)

- `u` rows `Plat Yoruba` / `Plat yorouba` — OK (anchored on §3 convention, §5): ruled mechanism, 2018-19 spelling, `ou` family; `Yorouba` untouched (§4).
- No code change: `_unit_code_table`, `_served_units`, 2018-19 `_unit_labels` unchanged (§2 reuse); no alias added (§1).
- Measured cold, private roots, base `3364ad412` (+ the issue-1565 commit, no crop/input effect) vs candidate: `crop_production` 24,705 rows; 2018-19 `assert_frame_equal`; 2021-22 `assert_frame_equal` once base's `Plat Yoruba` is read as `Plat yorouba` on `u` (1,254) and `Unit_sold` (363). `plot_inputs` `assert_frame_equal` both waves (35,100). `harvest_kg` equal; `harvest_kg_factors` equal up to the relabel. Seed-to-harvest on `(t, i, crop)` unchanged: 2021-22 cowpea 974/984, rice 290/291 (the issue's 0/984, 0/291 predate PR #1878's crop aliases).
- Hash census: 100 of 2,879 move, all Burkina (25 country, 25 x 3 waves); no other country.

