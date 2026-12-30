# Prior-Art Ledger — EthiopiaRHS 1999 `roster.tab` vs 1997 `age_sex_r4.dta` & Round 3 `reltn3` (GH #2565)

> Living, git-tracked prior-art ledger for GH #2565, inheriting the repo §0
> baseline in [STANDING.md](STANDING.md), `CLAUDE.md`, and
> `lsms_library/data_info.yml`.

**Search tier used:** ripgrep + git (floor) at `7742cbcd45797ffb33fda6aaf60e43bbcab80dae`. GitNexus was not used.

## §1 Task, restated

Read-only forensic audit and regression-pinning task for `Country('EthiopiaRHS')`
wave `1999` (`household_roster`, `sample`, `cluster_features`, and derived
`household_characteristics`), preserving all currently served rows and moving
zero cache hashes per GH #2565 ("Keep the present records and caveat in the
meantime. Consumption records alone cannot establish roster membership."):

1. Verify `EthiopiaRHS/1999/Data/roster.tab` (149 columns, 10,788 person-rows,
   1,475 households across 18 peasant associations) against
   `EthiopiaRHS/1997/Data/age_sex_r4.dta` (8 columns, 10,788 rows, 1,475
   households): confirm exact column-by-column agreement (values, `NaN`
   positions, row order) on all 8 shared columns (`q1a`, `q1b`, `q1c`, `q1d`,
   `pid`, `sex`, `age4`, `reltn4`) and prove why formatted served `i` has zero
   overlap between `1997` (`[q1c, q1d]` -> `<q1c>_<q1d>`) and `1999` (`[q1c, hh]`
   -> `<q1c>_<q1c>.<q1d>.`, where `hh` is a Ctrl-F search string).
2. Classify all 149 columns of `1999/Data/roster.tab` (using both column
   structure and Stata 6 variable labels) to establish definitively whether any
   Round 5 (1999) demographic, presence, age, or relationship column exists, or
   whether the file is a pre-Round-5 master tracking list compiled through
   Round 4 (1997).
3. Audit every remaining held file in `EthiopiaRHS/1999/Data/` (all 12 files),
   `EthiopiaRHS/1999/Documentation/`, and the `2004`/`2009` aggregate waves
   (especially the `*5` slices in `2004/Data/consumptionaggregates_123456.tab`
   and `2004/Data/livestockaggregates_123456.tab`) to determine whether any held
   file supplies a Round 5 (`P1sec1.dta` / `hhnumber`-keyed) person roster and
   how genuine Round 5 household aggregates compare to `roster.tab`.
4. Expose read-only audit helpers in `lsms_library/_erhs_1999_roster_audit.py`
   (unimported by builders -> 0 cache hashes moved) and cover both synthetic
   offline edge cases and `@pytest.mark.requires_s3` held-data aggregate pins in
   `tests/test_gh2565_erhs_1999_roster_tracking.py`.

## §2 Existing machinery (this task's area)

| symbol | path:line | what it does | tested? | reuse / extend / new |
|--------|-----------|--------------|---------|----------------------|
| `ethiopiarhs.i`, `ethiopiarhs.household_roster`, `ethiopiarhs.sample`, `ethiopiarhs.cluster_features` | `lsms_library/countries/EthiopiaRHS/_/ethiopiarhs.py:72-415` | Formats composite `(village, hh_no)` keys, cleans blank `Relationship` labels (`-9` -> `pd.NA`), dedups `sample`/`cluster_features` | via `Country('EthiopiaRHS')` wave builds | reuse (read-only; do NOT mutate `ethiopiarhs.py`) |
| `1997/_/data_info.yml`, `1999/_/data_info.yml`, `2004/_/data_info.yml`, `2009/_/data_info.yml` | `lsms_library/countries/EthiopiaRHS/{1997,1999,2004,2009}/_/data_info.yml` | Declares wave file wiring: `1997` reads `age_sex_r4.dta` (`[q1c, q1d]`, `age4`, `reltn4`); `1999` reads `roster.tab` (`[q1c, hh]`, `age4`, `reltn3`) plus 1989 `*lvs5`/`*inc5` | via `Wave.grab_data` | reuse (read-only; zero config edits) |
| `transformations.roster_to_characteristics` | `lsms_library/transformations.py:936` | Derives `household_characteristics` (14 age-sex bins + `log HSize`) from `household_roster` | via `Country._ROSTER_DERIVED` | reuse in held-data equivalence check |
| `local_tools.get_dataframe`, `local_tools.format_id` | `lsms_library/local_tools.py:805`, `lsms_library/local_tools.py` | Sanctioned DVC/local reader and scalar ID formatter | yes | reuse directly in `_erhs_1999_roster_audit.py` |
| `_build_registry._BUILD_TRANSFORMS` | `lsms_library/_build_registry.py` | Tracks build-time transforms that enter cache hashes | cache tests | assert non-registration of audit module |
| `lsms_library/_erhs_1999_roster_audit.py` | new module | Read-only forensic classification, exact 8-column comparison, formatted-ID divergence, round provenance, R5 aggregate overlap, and 1999 Data inventory | `tests/test_gh2565_erhs_1999_roster_tracking.py` | new (top-level read-only module, unimported by builders) |

## §3 Definitions & conventions in force

- **Sanctioned IO & Pandas 3.0**: per [STANDING.md](STANDING.md) §3–§4 (`get_dataframe`, `countries_root`, no `inplace=`, nullable `'boolean'`/`'Int64'`/`'string'` dtypes).
- **ERHS `1999` roster caveat (`GH #2565`)**: `lsms_library/countries/EthiopiaRHS/_/CONTENTS.org` lines 67, 76–77, 98, 128–160, 175–176, 580–594, 1058–1072. Documents the 8-column match with `age_sex_r4.dta`, `[q1c, hh]` vs `[q1c, q1d]` zero overlap, `age4`/`reltn3` wiring, absence of the three 1999 productivity villages (Oda Dawata, Bako Tibe, Somodo), and the 251-entry IFPRI Dataverse inventory lacking `p1sec1`/`r5p1s1`.
- **ERHS `sample` & equal weights (`GH #1577`, `GH #1741`)**: `lsms_library/countries/EthiopiaRHS/_/CONTENTS.org` lines 84–126. `1999` `sample` inherits `roster.tab` (`1,475` households, `18` PA codes, unit weights `1.0`, `strata = v`).
- **ERHS `*lvs5.tab` / `*inc5.tab` wrong-wave defect**: `lsms_library/countries/EthiopiaRHS/_/CONTENTS.org` lines 225–352 and `1999/_/data_info.yml` lines 82–227. All 11 files are 1989 IFPRI village data (confirmed in Dercon & Hoddinott 2011, pp. 13–14, Section 4 "The 1989 data").
- **ERHS Round 5 instrument & archive specification**: `1999/Documentation/Overview and Acknowledgements and Data Description.pdf` (Dercon & Hoddinott, July 20, 2011): p. 4–5 (Round 5 uses `hhnumber` and 5-digit `pa` codes `10101..30420` recoded to `paid = 1..20`), p. 6 (three extra 1999 villages: Oda Dawata, Bako Tibe, Somodo), p. 11 Table 3 (Round 5 fieldwork occurred June–September 1999 — 3–6 months after the `11 3.3.99 roster.tab` filename date), p. 20 Appendix (Round 5 roster file is `P1sec1.dta`, "Part1, section 1: Household roster, members in round 5, and new members"; `Table of Contents.pdf` p. 1 lists 32 Stata files in ERHS Round 5).
- **ERHS Round 5 questionnaire (`1999/Documentation/ERHS_hhquestionnaire_1999.pdf`)**: pp. 5, 7, 9–10. Section 1A measures status *compared to Round 4*, codes main activity `1..21` (not R1–R4's `10..80`), and assigns new Round 5 members ID codes `71..80` (Table 1A continued, p. 10).

## §4 Invariants & assumptions

- Repo-wide invariants per [STANDING.md](STANDING.md) §4.
- **Zero served-data mutation & zero cache-hash movement**: do NOT edit `EthiopiaRHS/_/ethiopiarhs.py`, `data_scheme.yml`, `1999/_/data_info.yml`, `1997/_/data_info.yml`, `tests/fixtures/`, `pyproject.toml`, `poetry.lock`, `dvc.lock`, or `.github/pr_data_shards.json`. Do NOT edit `EthiopiaRHS/_/CONTENTS.org` in git (conflict avoidance with sibling branch; propose text externally).
- **No hardcoded 64-char cache hashes in tests**: prove `0` cache-hash coupling structurally via AST import scan of `lsms_library/`, `_BUILD_TRANSFORMS` non-registration, and deterministic 64-char lowercase hex hash computation.
- **Wave-scoped L1 verification**: held-data tests in `tests/test_gh2565_erhs_1999_roster_tracking.py` read admitted waves (`1994a`, `1995`, `1997`, `1999`, `2004`, `2009`) via `get_dataframe` and `Wave.grab_data` without triggering an unscoped `Country('EthiopiaRHS').sample()` across unadmitted waves (`1989`, `1994b`).
- **Privacy**: never include real household identifiers in code, ledgers, tests, or synthetic fixtures; report aggregate counts, distributions, and masked structural patterns (e.g., `D.D.`) only.

## §5 Reuse decision

| quantity | decision (reuse / extend / new) | reason |
|----------|--------------------------------|--------|
| Source file reads | reuse `local_tools.get_dataframe` + `paths.countries_root` | Sanctioned IO chain (§0 baseline) |
| Composite ID formatting in divergence check | reuse `local_tools.format_id` | Mirrors `ethiopiarhs.i` without importing country scripts into top-level audit module |
| Derived `household_characteristics` check | reuse `transformations.roster_to_characteristics` | Tests exact 1997 vs 1999 derived equivalence on wave-scoped grabs |
| 149-column classification, 8-field comparison, round provenance, R5 aggregate overlap, 1999 Data inventory | new in `lsms_library/_erhs_1999_roster_audit.py` | No existing audit module covers ERHS Round 5 tracking-file forensics; kept isolated from builders so zero cache hashes move |

## §6 Open questions for the human

- **External Round 5 `P1sec1.dta` acquisition vs API representation (Tier C/D)**: The held IFPRI Dataverse deposit (`doi:10.7910/DVN/T8G8IV`, 251 files) does not include `P1sec1.dta` (or any of the 32 Round 5 Stata files listed in Dercon & Hoddinott Appendix p. 20 / `Table of Contents.pdf` p. 1), and all 12 files currently in `1999/Data/` are pre-Round-5 (`roster.tab` through Round 4; 7 `*lvs5.tab` + 4 `*inc5.tab` from 1989). Maintainer ruling is needed on whether to (a) acquire `P1sec1.dta` from an alternative ERHS release/deposit, (b) retire `1999` from `household_roster` (like `2004`/`2009`, which ship no person roster) and wire `1999` `sample`/`consumption`/`livestock` off the genuine Round 5 `*5` slices of `2004/Data/{consumption,livestock}aggregates_123456.tab` (1,452 HH each, 18 core PAs — still missing the 3 extra 1999 productivity villages), or (c) retain the present `1999` records with the caveat until Round 5 raw files are sourced. Note also that `1997/Data/age_sex_r4.dta` itself retains all 10,788 cumulative rows from `roster.tab` — including 1,014 deceased (`status in {3, 6}`) and 1,057 departed (`status == 4`) individuals — which warrants a separate adjudication on whether `1997` `household_roster` should remain unfiltered or filter on Round 4 presence.

---
### Phase 3 — verification (fill at task end)
Anchored check against §§2–5 on branch `dispatch/835e8c78db584c5a8fa7aa326664d595`:

- `lsms_library/_erhs_1999_roster_audit.py` — **OK** (§2, §3, §4, §5): read-only forensic helpers (`classify_roster_columns`, `compare_tracking_to_reference`, `diagnose_formatted_id_divergence`, `audit_roster_round_provenance`, `audit_r5_aggregate_overlap`, `audit_held_1999_data_inventory`, `audit_erhs_1999_roster`); uses only `get_dataframe`, `format_id`, `countries_root`; unimported by all builders/core (`0` cache hashes moved); exposes zero individual household IDs.
- `tests/test_gh2565_erhs_1999_roster_tracking.py` — **OK** (§4): offline synthetic unit tests + structural AST / `_BUILD_TRANSFORMS` / deterministic 64-hex hash isolation tests (zero hardcoded digests) + `@pytest.mark.requires_s3` held-data L1 aggregate pins verified directly against node-local L1 blobs with zero runtime `pytest.skip(...)` and zero household IDs leaked.
- Served `EthiopiaRHS` config & code (`ethiopiarhs.py`, `data_scheme.yml`, `*/_/data_info.yml`, `CONTENTS.org`) — **OK** (§4): untouched in git; proposed `CONTENTS.org` note delivered externally to avoid conflict with sibling branch.
