# EthiopiaRHS harvest coverage and own-food quantities (#1882, #2067)

**Search tier** — Git and ripgrep at `60ea6d443`. GitNexus and the shared
prior-art skill were unavailable. This uses the repository template and
`STANDING.md`. Country paths below are relative to
`lsms_library/countries/EthiopiaRHS/`.

## §1 Task

Trace the scope of the 1994a household crop aggregate, possible original
harvest lines and the separate own-food question. Check how the 1997
own-food field survives decoding. Preserve the current observations,
labels, units and treatment of missing values.

## §2 Existing machinery

| Location | Reuse and checks |
|---|---|
| `1994a/_/data_info.yml:234–269`, `_/ethiopiarhs.py:701–750` | Wide production and planted-area pairs, household by crop. See the #438 design in `slurm_logs/2026-06-15_ehcvm_parity/`, #1964 in `_/CONTENTS.org` and `tests/test_gh1964_relabel_sum.py`. |
| `1994a/_/data_info.yml:39–78`, `1997/_/data_info.yml:58–95`, `_/ethiopiarhs.py:83–153,307–366,427–477` | Household pair, food by source, equal-line removal, sample. See ledgers `323-ethiopiarhs` (final section), `1983-food-nine-candidates` and `tests/test_ethiopiarhs_double_punch.py`. |
| `_/categorical_mapping.org:193–322,366–466,498`, `country.py:5963` | Round-specific food columns, label selector and separate price list. `tests/test_gh2340_ethiopiarhs_food_codes.py` checks the crosswalk. |
| `lsms_library/categorical_mapping/u.org:29–34`, `country.py:4376,5795` | Country applies the global spelling table after the wave melt. Food unit 1 becomes `kg`, then `Kg`. |
| `country.py:5017,6664`, `recall.py:133,585` | Sample join and food-only recall. See ledger `851-recall-record-food-tables-20261224` and `tests/test_recall_record.py`. |
| `local_tools.py:2419,2923`, `missing_codes.py:252,1251`, `transformations.py:6325` | Native and decoded reads, unit rule. See ledger `2457-other-unit-no-average` and `tests/test_ethiopiarhs_units_1044.py`. |

## §3 Definitions and conventions

Use `STANDING.md` §3, `CLAUDE.md` sections on derived tables and missing
codes, `lsms_library/data_info.yml` (index info, crop production and food
acquired) and `_/data_scheme.yml:122–145,168–195`. The country serves a
household crop total without a plot axis. A food source has its own unit.

## §4 Invariants

Follow `STANDING.md` §4. Check numeric association and within-association
household number together. Test joins in both directions. Distinguish
a recorded zero, area without output, and no row. Keep question, crop
code list, season and unit evidence specific to each file. The plot
intercrop question (#2316) and the 1999 dating and linkage problems
(#468, #2565) cannot settle either issue.

## §5 Reuse decision

Reuse the Country and Wave mappings, hooks, food code lists, recall
attachment and native reader. Add only country notes and synthetic
regression checks for the gaps above. Keep source comparisons outside
the build. No new serving or estimation path.

## §6 Open questions for the maintainer

- Which documented harvest question(s), codes and units feed the released
  R1 aggregate? A new source or an additional season needs a separately
  reviewed join and scope decision.
- Does the R4 entry or cleaning convention reserve or cap the value in
  `food4.dta` field `q36_3a`? No rule follows from frequency alone.

### Phase 3 — verification

- `_/CONTENTS.org` #1882 — OK (§§2–4, 6). The absence applies to the
  served crop table. The #1964 cereal work identifies a separate harvest
  file. Its crop dictionary, units, household linkage for beans and the
  seasons behind the aggregate still need source evidence.
- `_/CONTENTS.org` #2067 — OK (§§2–4, 6). The #1983 screen stands. The
  entry for 99 in `_/missing_codes_tier_a.yml:51–56` concerns a unit,
  and no quantity decision follows from #2457.
- `erhs`, `_wave`, `harvest` and the five tests in
  `tests/test_gh1882_2067_ethiopiarhs.py` — OK (§§2–5). Synthetic rows
  exercise the actual declarations, missing-code hook, reshaping, label
  warning, food-only recall and unit spellings. No runtime change.
- Focused suite on the prepared image, 60 passed, zero skipped. Excluded
  live tests. The private reader was unavailable here. The separate
  verification program checks the held sources and API for both issues.
