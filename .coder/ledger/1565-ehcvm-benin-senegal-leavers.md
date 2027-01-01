# Prior-Art Ledger — GH #1565 Audit & #1908 `Departed` Simulation (`Benin` & `Senegal` `2021-22`)

> Per-task ledger. Inherits `.coder/ledger/STANDING.md` and `.coder/ledger/1565-burkina-2021-leavers.md`;
> cites `CLAUDE.md`, `lsms_library/data_info.yml`, and country `_/CONTENTS.org` files rather than
> re-copying them. Base `a7a1d18e50acb7244a581c735870822e5d8ee580` (`development`).

**Search tier used:** ripgrep + git + held-data inspection (floor). GitNexus was not used.

## §1 Task, restated

> **Ruled 2026-12-31 on #1565**, after this audit was written: the `#1908` form is adopted
> in both countries. The simulation here is not that implementation.

Provide a read-only diagnostic audit and `#1908` `Departed` / `DepartureReason`
adoption simulation for two EHCVM `2021-22` panel-leaver countries
under GH `#1565`: **`Benin`** (`6,138` leavers) and **`Senegal`** (`15,202` panel leavers,
previously mislabelled as `15,201` "CAPI preload ghost rows" in GH `#813`).

Deliverables (no framework or country config file changes):
1. This ledger (`.coder/ledger/1565-ehcvm-benin-senegal-leavers.md`).
2. Standalone unimported diagnostic module `lsms_library/_ehcvm_benin_senegal_leavers_audit.py`.
3. Offline + `@pytest.mark.requires_s3` test suite `tests/test_gh1565_ehcvm_benin_senegal_leavers.py`.

## §2 Existing machinery (this task's area)

| symbol | path:line | what it does | tested? | reuse / extend / new |
|--------|-----------|--------------|---------|----------------------|
| Canonical `Departed` column | `lsms_library/data_info.yml:894-911` | Optional canonical `bool` column on `household_roster` (promoted by 2026-12-01 `#1908` ruling); documents `df[df['Departed'].ne(True)]`, which drops the earlier wave (see Phase 3) | `tests/test_gh1565_burkina_leavers.py` | **cite & mirror** in simulation |
| Burkina `departed_members` | `lsms_library/countries/Burkina_Faso/2021-22/_/mapping.py:390-427` | Maps `s01q00aa` -> `Departed`, `s01q00b` -> `DepartureReason`; refuses unknown answers, stray reason on non-leaver, or `s01q12` on leaver | `tests/test_gh1565_burkina_leavers.py` | **mirror contract** in read-only audit module (no cross-country import of wave `mapping.py`) |
| Guinea-Bissau `household_roster` / `withhold_departed_months` | `lsms_library/countries/Guinea-Bissau/2021-22/_/mapping.py:67-142` | Serves 341 leavers with `Departed=True`, `MonthsSpent=NA`, registered withholding key for 12 answered `s01q12` rows | `tests/test_gnb_2021_wave.py` | **cite precedent** (neither Benin nor Senegal has any leaver `s01q12` answer, so no withholding key is needed) |
| Benin `2021-22` `household_roster` & `members` | `lsms_library/countries/Benin/2021-22/_/mapping.py:121-139, 444-455` | Drops `s01q00aa == 'non'` (`6,138` rows) in `household_roster` and `people_last7days`; casts `MonthsSpent` to non-nullable `int64` | Benin roster/panel tests | **audit & simulate** (untouched in this PR) |
| Senegal `2021-22` `household_roster` & `Relationship` | `lsms_library/countries/Senegal/2021-22/_/mapping.py:254-273, 441-464` | Drops rows via `dropna(subset=['Sex', 'Age', 'Relationship'], how='all')` (`15,201` rows) without reading `s01q00aa` or `s01q00b`; leaks `1` departed row carrying live `s01q02` | Senegal roster tests | **audit & simulate** (untouched in this PR) |
| `roster_to_characteristics` | `lsms_library/transformations.py:745-945` | Runtime derivation of `household_characteristics`; skips rows with `MonthsSpent` NA (unless `ResidenceMissingCode=True`) and drops rows with `Sex`/`Age` NA | `tests/test_roster_residence_filter.py`, `tests/test_gh1565_burkina_leavers.py` | **reuse directly** in the simulation |
| `_expand_kinship` & `_finalize_result` `dropna(how='all')` | `lsms_library/country.py:6596-6634` | Kinship expansion on `Relationship` and all-null row safety net | core roster & schema tests | **reuse** in simulation |
| `get_dataframe` / `countries_root` / `Country` | `lsms_library/local_tools.py`, `lsms_library/paths.py`, `lsms_library/country.py` | Sanctioned IO and API readers (`STANDING.md` §2/§4) | core suite | **reuse** exclusively |
| `_build_registry._BUILD_TRANSFORMS` / `_closure_parts` | `lsms_library/_build_registry.py:70, 712` | Build-closure hashing registry | build-registry tests | **reuse** for a static reachability check |

## §3 Definitions & conventions in force

- **`#1908` / `#1565` `Departed` contract** (`lsms_library/data_info.yml:894-911`; `Burkina_Faso/_/CONTENTS.org:5170-5225`; `Guinea-Bissau/_/CONTENTS.org:1173-1208`):
  - `Departed` (`boolean`, canonical optional): `True` on `s01q00aa == 'non'`, `False` on every other `2021-22` row (including unasked new members), `NA` on waves that do not ask (`2018-19`).
  - `DepartureReason` (`string`, country optional): raw decoded `s01q00b` label on `Departed == True` rows only, `NA` elsewhere.
  - `MonthsSpent` (`Float64`, canonical optional since GH `#2031`): `NA` on departed rows so `household_characteristics` and household size are unchanged.
  - Current-member filter: `df[df['Departed'].ne(True).fillna(True)]`. Without the `fillna`, a wave whose `Departed` is `NA` is dropped.
- **Country idiosyncrasies documented in `_/CONTENTS.org`**:
  - `Benin/_/CONTENTS.org:947-952, 1362-1366, 1382-1386, 1453-1478`: documents the `6,138` `s01q00aa = non` leavers (blank `Sex`/`Relationship`/`Age`/`s01q12`, `s01q00b` on `6,137`, `s01q00c` on `6,135`, free text on `345`, `s01q07` on `4`), and the `63` `PanelHH = Panel` households unlinked in GH `#1705` because every preloaded member left (`81` households total under the roster condition).
  - `Senegal/_/CONTENTS.org:783-819` (GH `#813`) and `:2086-2157` (GH `#2425`): GH `#813` diagnosed `15,201` dropped `s01_me_sen2021.dta` rows as "CAPI ghost rows. The preload offered people whom the interviewer did not enrol" without inspecting `s01q00aa` or `s01q00b`. **This audit contradicts that framing**: all `15,202` rows absent from `ehcvm_individu_sen2021.dta` are explicitly answered panel leavers (`s01q00aa = non`, `s01q00b` coded on `15,202 / 15,202` = `100.00%`, `s01q00c` answered on `15,202 / 15,202`), **`0` are blank preload ghost slots**, and **`1` of the `15,202` leavers** carries a live `s01q02` (`Autres Parents du CM/Conjoint`) and currently leaks through Senegal's `dropna(subset=['Sex', 'Age', 'Relationship'], how='all')` hook into the served `63,531`-row `2021-22` roster (vs `63,530` in `ehcvm_individu_sen2021.dta`).

## §4 Invariants & assumptions (measured on held `2021-22` `.dta` files)

- **Benin `2021-22` (`s01_me_ben2021.dta`, `48,798` rows, `8,032` HHs, `100%` in `s00`)**:
  - `s01q00aa`: `oui` `31,592`, `<NA>` `11,068`, `non` `6,138` (`2,860` HHs; `5,837` rows in `2,739` linked HHs, `301` rows in `121` unlinked HHs). `ehcvm_individu_ben2021.dta` = `42,660` = `31,592 + 11,068`.
  - Leaver live demographics: `0 / 6,138` populated (`Sex`, `Relationship`, `DOB`, `Age`, `s01q12`, `s01q13` all `0`); `0` preload columns exist in Benin's `s01`; `s01q07` (`Célibataire`) on `4` leavers.
  - `s01q00b` (14 coded labels, matching Burkina Faso's 14 codes): populated on `6,137 / 6,138` (`99.9837%`), `1` leaver (`vague=2`, `membres__id=18`) has `s01q00b = NA` (and `s01q00c = NA`); `0` non-leavers carry `s01q00b`.
  - `0` active members are wholly blank on live roster columns -> making `Departed` non-null on all `2021-22` rows resurrects zero non-leaver rows.
  - `s04a_me_ben2021.dta` (`48,798` rows) has `6,138` leaver rows with `0` genuinely non-empty answers; `people_last7days` filters via `mapping.members()`, independent of `household_roster`.
  - Note for future wiring: `Benin/2021-22/_/mapping.py:135` casts `MonthsSpent` to non-nullable `int64`, which will need to become nullable (`Int64` / `Float64`) when leavers are retained with `MonthsSpent = NA`.
- **Senegal `2021-22` (`s01_me_sen2021.dta`, `78,732` rows, `7,120` HHs, `100%` in `s00`)**:
  - `s01q00aa`: `oui` `47,045`, `<NA>` `16,485`, `non` `15,202` (`4,610` HHs; `14,837` rows in `4,470` linked HHs, `365` rows in `140` unlinked HHs). `ehcvm_individu_sen2021.dta` = `63,530` = `47,045 + 16,485`.
  - Decomposition of the `15,202` non-`ehcvm_individu` rows: **`15,202` explicit panel leavers with coded `s01q00b` (`100.00%`)**, **`0` leavers missing a reason**, **`0` blank preload ghost slots**, **`0` uninterviewed-household rows**.
  - `s01q00b` carries `15` coded labels: the same `14` codes as Burkina Faso / Benin plus code `15 = Déménagement` (`992` rows); `0` non-leavers carry `s01q00b`. `s01q00c` is non-null on `15,202 / 15,202` (with survey data-entry quirks: `1` `-1`, `15` `9999`, `218` calendar-year entries `1990-2025`).
  - Preload columns (`s01qpreload_pid/sex/age/relation`) are populated on `15,202 / 15,130 / 15,129 / 15,201` of the `15,202` leavers (and `15,200 / 15,201` of the dropped subset, explaining the GH `#813` count).
  - Live demographics on leavers: `0` `s01q01`, `0` `s01q03a-c`, `0` `s01q04a`, `0` `s01q12`, `0` `s01q13`, **`1` `s01q02` (`Autres Parents du CM/Conjoint`, whose kinship `(Generation, Distance, Affinity)` is all `NA`)**. That `1` row currently leaks past Senegal's `dropna(subset=['Sex', 'Age', 'Relationship'], how='all')` into served `household_roster` (`63,531` vs `63,530` in `ehcvm_individu`).
  - `0` active members are wholly blank on live roster columns.
  - `s04a_me_sen2021.dta` (`54,526` rows) contains `0` leaver rows (and Senegal does not wire `2021-22` `people_last7days`).
- **The absent people are the departed people.** In both files the person key `(grappe, menage, membres__id)` is complete and unique, no `individu` person is missing from `s01`, and the rows absent from `individu` are exactly the rows with `s01q00aa = non`, compared person by person rather than by total.
- `_ehcvm_benin_senegal_leavers_audit.py` is not imported by a builder, checked statically. No before/after hash comparison was made.

## §5 Reuse decision

| quantity | decision | reason |
|----------|----------|--------|
| `Departed` / `DepartureReason` rule | mirror `Burkina_Faso/2021-22/_/mapping.py:departed_members` | established `#1908` contract; standalone audit module avoids importing wave `mapping.py` |
| `household_characteristics` invariance | reuse `transformations.roster_to_characteristics` | exact runtime derivation path (`STANDING.md` §2) |
| Kinship expansion | reuse `Country._expand_kinship` / served kinship check | avoids reinventing `kinship.yml` logic (`STANDING.md` §2) |
| Raw `.dta` / API IO | reuse `get_dataframe`, `countries_root`, `Country` | sanctioned IO only (`STANDING.md` §4) |

## §6 For the implementation (the adoption itself was ruled on 2026-12-31)

1. **Benin `2021-22`**: `6,138` leavers (`6,137` coded `DepartureReason`, `1` `NA` `DepartureReason` — unlike Burkina's `100%` coded rate, Benin's test/hook must allow `DepartureReason = NA` on that `1` `s01q00aa = non` row).
2. **Senegal `2021-22`**: `15,202` leavers (`100.00%` coded `DepartureReason`, `0` blank preload ghosts), replacing the `dropna(subset=['Sex', 'Age', 'Relationship'], how='all')` heuristic. This audit found no ruling that blanks a live answer, so the `1` departed row with a live `s01q02 = 'Autres Parents du CM/Conjoint'` keeps it, as Guinea-Bissau's leavers keep a recorded `Sex` (`246/341`). Its kinship columns are `NA` with or without the label. Still open: whether Senegal's `s01qpreload_*` columns stay unread (recommended, matching Burkina/Benin/Guinea-Bissau live-column parity).
3. **Unlinked all-preloaded-left households**: Both Benin (`121` unlinked HHs holding `301` leavers, including the `63` GH `#1705` unlinked `PanelHH=Panel` HHs) and Senegal (`140` unlinked HHs holding `365` leavers, including the `69` GH `#2425` unlinked `Nouveau Ménage` HHs) carry `s01q00aa = non` rows under their own `E2_` / new IDs — identical to Guinea-Bissau (`227 / 341` leavers in `Ménage non-panel` HHs). Serving all `s01q00aa = non` rows uniformly matches Burkina and Guinea-Bissau.

---
### Phase 3 — verification

- Standalone module `lsms_library/_ehcvm_benin_senegal_leavers_audit.py` — OK: unimported by all builders, zero mutation of inputs, sanctioned IO only (`get_dataframe`, `countries_root`, `Country`, `roster_to_characteristics`, `_expand_kinship`).
- Test suite `tests/test_gh1565_ehcvm_benin_senegal_leavers.py` — OK:
  - Offline pytest (`-m "not requires_s3"`): `4 passed, 4 deselected`.
  - Standard pytest (unmodified `conftest.py`, no S3 reader creds in isolated environment): `4 passed, 4 skipped` (`requires_s3` collection skip).
  - Direct execution of all `4` `TestHeldDataGH1565` methods against the local L1/L2 cache: `4 / 4 PASSED` (`Benin` `6,138` leavers & `6,137 / 6,138` coded reasons; `Senegal` `15,202 / 15,202` coded leavers, `0` blank preload ghosts, `1` leaked leaver; `household_characteristics` equal before and after in both countries).
- **Doc note surfaced during verification**: on canonical nullable `boolean` `Departed`, `pd.NA != True` evaluates to `<NA>`, so bare `df[df['Departed'].ne(True)]` (documented in `lsms_library/data_info.yml:905`) works within `2021-22` (no `NA`s) but silently drops `2018-19` (`Departed = NA`); across waves the NA-safe idiom is `df[df['Departed'].ne(True).fillna(True)]` (or `df[~df['Departed'].fillna(False)]`). Recorded for maintainer follow-up; `data_info.yml` untouched here.
- `scripts/api_surface_audit.py --strict` — OK (exit `0`, `hashed build inputs untracked by git: none`).
- Static reachability — OK: no `_BUILD_TRANSFORMS` closure contains `_ehcvm_benin_senegal_leavers_audit`, `0` in-tree `.parquet` files under `lsms_library/countries/`.

- 2026-12-31: the 45 preloaded-roster links of GH #1738 move the Benin split to 5,851 rows in 2,748 linked households and 287 rows in 112 unlinked households (was 5,837 / 2,739 and 301 / 121). The test pins follow.
