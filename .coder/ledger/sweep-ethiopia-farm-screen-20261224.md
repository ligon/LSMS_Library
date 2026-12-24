# Prior-Art Ledger: Ethiopia 2021-22 household cropping screen (issue 2347)

**Search tier used:** ripgrep + git (GitNexus not available on Savio).  Base `179d73893`.

## Task
Serve section 12C Q1 of the household questionnaire in `farm_participation`, keeping yes, no,
no answer and not asked apart.

## Reused, unchanged
- `lsms_library/farm_participation.py` (`Question`, `Source`, `Screen`, `read_screen`, `build`,
  `check_spine`) and the closed vocabularies in `data_info.yml`.  `crops` / `12_months` /
  `cover` already describe the question.  An edit to either would have rebuilt other countries.
- The YAML route with a `mapping.py` hook, as ruled for Mali 2021-22 (`SkunkWorks/
  farm_participation.org`, ruling Q10 (d)): the Ethiopia Makefile is pinned by digest for
  `plot_features` (`Independent Wave Leaves`), so it gets no new rule.

## Decisions
- `not-asked` is certified by cover Q13 (`saq13`), which splits the release exactly
  (2,875 / 2,084).  The builder writes a screen's name as the `Routing`, so the hook passes the
  households with a Yes as a screen named `sect_cover_hh_w5.saq13 = 1`.
- Membership of the post-planting cover was not used for the routing: it disagrees with the
  screen file on 65 households (55 on neither, 10 on both).
- The five blanks are `no-answer`: they are in the screen file and were routed to the section.
- No row for the 40 households `sample()` knows only from the post-planting cover: rows are for
  households of the household cover (ruling 2 of 2026-12-21).
- Livestock (12D) and the earlier waves are reported in `CONTENTS.org`, not served.

## Who reads the table
`rg farm_participation lsms_library` finds the shared module, its registration, the attrs
carriers (`country.py`, `feature.py`) and the countries that build it.  No derived table and no
farm-status helper reads it, so no table takes a No as "does not farm".

## Checks
- Cold build: 363 / 2,507 / 5 / 2,084; one row of `sample()` per row, same `v`.
- 27 other Ethiopia tables cold before and after: 3,823,616 rows equal, attrs and warnings too.
- Hashes: 30 of 583 tables (one new) and 150 of 2,457 table-waves (five new) move, all Ethiopia;
  no build or framework fingerprint moves.
- 15 mutants of the hook, all killed.  After the review the tests also fail on a `Season` value and on
  `Retrospective` = True.
