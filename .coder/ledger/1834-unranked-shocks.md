# Prior-Art Ledger: #1834 unranked experienced shocks (Tanzania, Malawi)

**Search tier used:** ripgrep + git floor (gitnexus not used). Inherits
`STANDING.md`; cites `CLAUDE.md` and `lsms_library/data_info.yml`.
Pinned base: `44a92158d`.

## §1 Task, restated

Ruling (@ligon, 2026-12-01, issue 1834): `shocks` in Tanzania NPS R4 and
Malawi 2019-20 serves only the RANKED shocks, because follow-ups (effects,
coping) are asked only of ranked shocks and the finalizer's global all-null
drop deletes every unranked experienced row. Serve every experienced shock
as a row at the existing `(t, i, Shock)` grain: the rank (1-3) as a column,
NA rank and follow-ups on unranked rows, and an explicit source-backed
occurrence marker so the all-null rule (left unchanged) keeps the row.
Then apply the same rule to the other Tanzania and Malawi `shocks` waves
whose source has an explicit occurrence question and a rank.

## §2 Existing machinery (this task's area)

| symbol | path:line | what it does | tested? | reuse / extend / new |
|---|---|---|---|---|
| global all-null drop | `lsms_library/country.py:4548-4569` | `dropna(how='all')` in `_finalize_result` | integration | reuse unchanged (ruling) |
| `normalise_coping` | `lsms_library/coping.py:260` | read-time HowCoped filler rules and `HowCopedSet`; keeps rows with no content | `tests/test_coping.py`, `tests/test_gh1562_coping_build.py` | reuse unchanged |
| `_enforce_canonical_dtypes` | `lsms_library/country.py:9371` | casts columns per `data_info.yml` (`bool` -> boolean, `int` -> Int64) | schema tests | reuse: register the new columns there |
| TZ UPD producer | `countries/Tanzania/2008-15/_/shocks.py` | `hr_01 == 'YES'` filter, effects/coping projection, asserted UPHI collapse | `tests/test_gh637_tanzania_shocks_household_id.py` (S3) | extend: add `Experienced`, `Rank` |
| TZ 2019-20 / 2020-21 YAML | `countries/Tanzania/{2019-20,2020-21}/_/data_info.yml` shocks | the SERVED route ("YAML before the extant scripts", `Tanzania/_/CONTENTS.org:2884`); reads every Q1 row, no filter; the all-null drop removed the NO rows | same (S3) | extend: read Q1/Q2, filter in a hook |
| TZ 2019-20 / 2020-21 scripts | `countries/Tanzania/{2019-20,2020-21}/_/shocks.py` | `hh_r01` YES filter; the Make-backend producer | same (S3) | extend: same rule |
| TZ concatenator | `countries/Tanzania/_/shocks.py` | concat wave parquets, `id_walk` | `tests/test_gh1287_tanzania_concatenator_refusal.py` | reuse unchanged (new columns pass through; its column-drop branch only fires on non-canonical index names) |
| Malawi Module U YAML | `countries/Malawi/{2010-11,2013-14,2016-17,2019-20}/_/data_info.yml` shocks; 2004-05 Module AB | effects and coping, no occurrence or rank read | `tests/test_shocks_malawi_iraq_food_effects.py` | extend: read occurrence and rank |
| Malawi 2024-25 hook | `countries/Malawi/2024-25/_/mapping.py:13` | IHS6/IHPS grid checks, drops refresh copies | `tests/test_gh1275_malawi_shocks.py` | extend: then apply the occurrence rule |
| occurrence-filter precedent | `countries/Iraq/2012/_/2012.py:31`, `countries/Liberia/2018-19/_/mapping.py:16` | df_edit hook keeps `Experienced == True`, then drops the flag | `tests/test_shocks_malawi_iraq_food_effects.py` | reuse the hook pattern; keep the flag |
| `Experienced` served precedent | `countries/Guatemala/_/data_scheme.yml:84-95`, `countries/Guatemala/2000/_/shocks.py:131-153` | bool occurrence flag, True on every served row | Guatemala build | reuse the name and meaning |
| `Occurrence` (Ethiopia) | `countries/Ethiopia/_/data_scheme.yml:46-59` | count of occurrences in last 12 months, country-only column | `tests/test_gh875_ethiopia_shocks_one_builder.py` | not reused (different recall; not canonical) |
| country hook dispatch | `lsms_library/country.py:1684-1693, 2862-2869, 1791` | a callable named after the table in `{country}.py` / wave modules is the df_edit hook; wave modules override (precedent: `Malawi/_/malawi.py` `interview_date`) | YAML-path tests | reuse: one rule per country in its own module (`Tanzania/_/tanzania_shocks.py`, `Malawi/_/malawi_shocks.py`), exposed as the `shocks` hook by a new country `_/mapping.py` whose namespace binds nothing else callable; also called by the TZ scripts and the MW 2024-25 hook |

## §3 Definitions and conventions in force

- `shocks` contract: `lsms_library/data_info.yml:679-795`. `HowCoped0..2`
  are reported positions; NA where not asked; `HowCopedSet` NA where no
  strategy is recorded. No `Experienced`, `Rank`, `Year`, `Onset` or
  `Occurrence` is registered at base.
- `optional: true` is country-grain; Site B audits required declared
  columns per wave (`CLAUDE.md`, "The Silent All-Null Read").
- Cache: every `.py` in a wave `_/` and in the country `_/` is a build input
  of every table of that wave / country (`country.py:1652-1657`); the
  country `data_scheme.yml` is in every L2-country hash (`country.py:4923`);
  the global `data_info.yml` is not a build input (`CLAUDE.md`, "Derived
  Values").
- Rulings: issue 1834 comment (2026-12-01); TZ R4 and MW 2019-20 notes in
  `Tanzania/_/CONTENTS.org:3410` and `Malawi/_/CONTENTS.org:6062`.

## §4 Invariants and assumptions

- Source structure, measured on the released files in the private root:

| wave | occurrence | rank | experienced | ranked | served at base |
|---|---|---|---:|---:|---:|
| TZ R1-R4 (UPD) | `hr_01` | `hr_02` labels MOST/SECOND/THIRD MOST SEVERE | 10,241 / 10,216 / 10,741 / 8,526 | 7,393 / 7,455 / 8,247 / 6,722 | 7,391 / 7,455 / 8,247 / 6,722 |
| TZ 2019-20 | `hh_r01` | `hh_r02` | 864 | 864 | 864 |
| TZ 2020-21 | `hh_r01` | `hh_r02` | 5,067 | 5,067 | 5,067 |
| MW 2004-05 | `ab01` | `ab03` (9 = Not ranked) | 49,038 (with repeated keys) | 28,404 | 28,389 |
| MW 2010-11 | `hh_u01` | `hh_u02` | 20,486 | 17,394 | 17,422 |
| MW 2013-14 | `hh_u01` | `hh_u02` | 15,095 | 9,933 | 9,952 |
| MW 2016-17 | `hh_u01` | `hh_u02` | 38,604 | 27,901 | 27,904 |
| MW 2019-20 | `hh_u01` | `hh_u02` | 44,757 | 21,024 | 21,024 |
| MW 2024-25 | `hh_u01` (CS and Panel) | `hh_u02` | 87,393 CS, 18,664 Panel | 30,568 CS, 6,496 Panel | 35,080 |

- Rows answered No on the screen but carrying follow-ups exist: TZ R4 1
  (4085-001, ranked), MW 2010-11 1, MW 2013-14 4 (3 ranked). Base served the
  five Malawi rows (no screen filter) and not the TZ row (YES pre-filter).
  Maintainer ruling 2026-12-01, "Keep with Experienced=False": serve all six
  as recorded. No row with a missing screen answer carries a follow-up.
- Recall (export labels): TZ R1-R3 five years, R4 / 2019-20 / 2020-21 two;
  MW 2004-05 five years, 2010-11 / 2013-14 / 2016-17 twelve months,
  2019-20 / 2024-25 three years (the IHS6 form says five).
- MW 2004-05 has 243 duplicated `(case_id, ab02)` source keys; 87 remain
  among `ab01 == Yes` rows (33 among rows with follow-ups at base).
- Tanzania 2008-15 UPHI copies are byte-identical on every `hr_*`
  (asserted in the producer), so a collapse that includes `Rank` and
  `Experienced` stays value-preserving.

- `Tanzania/_/tanzania.py` is pinned byte-for-byte by
  `tests/test_tanzania_labor_singletons_20261109.py:76` (GH #905 digest) and
  `Malawi/_/malawi.py` by the AST baseline in
  `tests/test_gh1190_selected_farm_carrier.py`; neither may carry the rule.
  `Country.formatting_functions` (`country.py:2863-2869`) collects every
  callable of `{country}.py` and the country `_/mapping.py` by name.

## §5 Reuse decision

| quantity | decision | reason |
|---|---|---|
| occurrence marker | reuse Guatemala's `Experienced` (bool), register optional in `data_info.yml` | an existing served name with exactly this meaning |
| rank | new optional canonical `Rank` (int) | no existing column; the ruling asks for it |
| row selection | reuse the Iraq/Liberia hook pattern, keeping the flag, one hook per country: Yes, or any rank / `Affected*` / `HowCoped*` answer; the flag is the answer as recorded | the ruling keeps the global all-null rule; the country module is already in every hash this change moves (every TZ/MW wave with shocks is edited and both `data_scheme.yml` move every L2-country hash) |
| effects / coping on unranked rows | reuse: NA, as the source leaves them | not asked |
| times / last date (MW U01_1, U01_2) | not served | no canonical column has that meaning (`Occurrence` is Ethiopia-only, 12-month count) |

## §6 Open questions for the human

- Whether to register a recall-scoped occurrence count / last-occurrence date
  column (MW `hh_u01_1`, `hh_u01_2a/b`; Ethiopia `Occurrence`). Blocks serving
  the U01 detail.

---
### Phase 3 -- verification

- `tanzania_shocks.experienced_shocks` via `Tanzania/_/mapping.py`, wave scripts and the 2019-20 /
  2020-21 YAML -- OK (anchored on §2 hook dispatch, §3 contract, §4 source
  table): the served route for the modern waves is the YAML (§2), and both
  routes now share the rule; base keys and existing columns unchanged, cold
  equals warm, counts equal the YES rows of §4.
- `malawi_shocks.experienced_shocks` via `Malawi/_/mapping.py`, the six wave YAMLs and the 2024-25
  hook -- OK (§2, §4): the occurrence rule runs after the 2024-25 grid checks,
  so those checks still see the full U01 grid. The No-with-follow-up rows
  of §4 are served with `Experienced` False, so no base row disappears.
- `diagnostics._check_no_constant_columns` -- OK (anchored on its own
  by-name exemption of `Derivation`): `Experienced` is exempt by name.
- `Experienced`, `Rank` in `lsms_library/data_info.yml` -- OK (§3, §5): reuses
  Guatemala's served name and meaning; not a build input (0 hashes moved in
  Guatemala, Ethiopia, Uganda, Liberia, Iraq).
- Global all-null drop and `normalise_coping` -- unchanged (§2).
- Not served: `hh_u01_1`, `hh_u01_2a/b` (§5, §6).
