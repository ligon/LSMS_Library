# Tanzania NPS household participation filters (GH #2211)

Search used Git history and ripgrep on the original Tanzania implementation
(931600a8b), the released table and the coverage correction at 8693b8e91.
GitNexus was unavailable. This extends the work in
`sweep-tanzania-participation-20261224.md` and inherits `STANDING.md`.

## §1 Task

Serve household V-2 in 2010-11 and U-2 in 2012-13 and 2014-15 Refresh.
Keep all existing farm gates, including their blanks. Correct the subject and
period of the 2012-13 livestock form's fishery referral.

## §2 Existing machinery

Paths refer to the base above, relative to `lsms_library/` or `lsms_library/countries/Tanzania/`.
Tests in this table are in `tests/test_farm_participation.py`.

| Location | Use | Check |
|---|---|---|
| `farm_participation.py:131,189,219,333,381` | Source, Question, read_screen, build and _answer distinguish instruments, absent forms and blank cells | test_every_state, test_blank_unobserved_without_routing |
| `farm_participation.py:495,527` | report comparable disagreements and counts | test_delivered |
| `_/tanzania_participation.py:26,31` | raw reads and question mapping for the household page | TestTanzaniaHelpers |
| `2008-15/_/farm_participation.py:47,134` | checked household lists, assembled separately for each round | test_delivered |
| `_/tanzania_nps_plots.py:103`, `_/tanzania_participation.py:82` | UPD correction and answer-level inputs | test_tanzania_corrected_round_3_keys |
| `country.py:2540`, `local_tools.py:4021,4042` | literal script paths include the source sidecars in cache hashes | test_scan_script_data_refs, test_source_fingerprint_prefers_sidecar in tests/test_cache_hash_invalidation.py |

## §3 Definitions

Use `data_info.yml` under `Index Info` and `Columns / farm_participation`,
`SkunkWorks/farm_participation.org` §§1.4, 2–5, and Tanzania
`_/CONTENTS.org` under “farm_participation: the filter questions”.
The household questionnaire is `cover`. The farm gates are `plot-roster`
and `agriculture-module`. U-2 asks separately about fishing or running a
fish farm and trading fish. The section 8 referral also names processing.

## §4 Invariants

Follow `STANDING.md` §§3–4 and `CLAUDE.md` on id_walk. Use distinct
(round, r_hhid) in the UPD. Round 3 and round 4 reuse 1,857 numbers.
Correct both native round-3 files before the framework's single ID walk.
Absence of a form is unobserved in both directions. Preserve the 362
Extended skips and the unserved 2019-20 reason. Do not turn routing into
participation, substitute the additional-plot gate, or infer a short-rains
year from a different form.

## §5 Reuse decisions

- Extend the household page mapping and the R3 derivation inputs together.
  Reuse the existing ID correction, value labels, spine and disagreement code.
- Reuse `Source(absent=())` for the two incomplete R3 instruments. Use a
  source per R4 sample within each question. Retire synthetic Refresh rows.
- Add the approved activity to both the builder and the canonical spellings.
  The old union omitted processing from the R3 referral. Leave other uses
  of that union alone.

## §6 Decisions

No open choices. The maintainer approved the three household files and the
R3 12-month referral on 2026-12-28, then confirmed that agricultural blanks
in these groups remain unobserved.

### Phase 3 — verification

- `ACTIVITIES`, `data_info.yml` and `round_3_questions` — OK (anchored on
  §§3, 5). Only the form's repeated referral includes processing. The
  canonical list and builder agree, and the two direct questions stay separate.
- `check_household_screen`, `U2_FIELDS`, `u2_questions`, `round_2`, `round_3`
  and `round_4` — OK (anchored on §§2–5). Existing `read_screen`, `label_class`
  and `build` handle all answers. The added checks enforce complete household
  pages for their own samples. All 82,078 restored codes match their files.
  Each file affects both the wave and the country cache fingerprint.
- `round_3_ids`, `inputs_y3_hhid_correction` and `derivations.yml` — OK
  (anchored on §§2, 4). The same correction used for plots links both files.
  Eighteen inputs match the 18 marked rows by household, question and code.
- `test_tanzania_household_and_farm_forms`, `test_delivered` and
  `test_tanzania_farm_participation_country_and_feature` — OK (anchored on
  §§3–4). Both interfaces preserve missing forms, recorded negatives and
  all 362 Extended skips. Restoring the earlier referral index for comparison
  gives identical values and types for all 72,279 rows outside the replaced
  Refresh placeholders.
