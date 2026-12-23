# Prior-Art Ledger: crop_disposition follow-ups to PR #2287 (issue 2015)

> Branch `sweep/crop-disposition-followup-20261223`, from `d7d874a7d` (the approved head of
> PR #2287).  Inherits `.coder/ledger/sweep-crop-disposition-value-20261222.md` (§§1-12) and
> `STANDING.md`; this file records only the follow-ups.

**Search tier used:** ripgrep+git floor (GitNexus unavailable on Savio; CLAUDE.md "Code
intelligence").  Call sites swept with `rg` before each edit.

## §1 Task, restated

The round 2 review of PR #2287 (`sucoder-dispatch/1a817e7f.../evidence/review.md`, APPROVE at
`d7d874a7d`) left five non-blocking findings for the lane (F6, the two `CLAUDE.md` edits, is
the coordinator's):

- **F1.** The served-data tests in `test_gh2015_crop_valuation.py` (7 sites) and
  `test_gh2264_crop_disposition_uses.py` (1 site) caught `Exception` and skipped, so a crash
  in the valuation read as "no microdata".  They must skip only on a source file not held.
- **F2.** A donor wave the call serves in which no `crop_production` row carries the section
  12 key (an unkeyed frame, or no rows) was valued without donors and no warning.
- **F3.** Two donor rules had no unit test: the donor's unit is `Unit_sold`, not the harvest
  `u`; the donor keeps its household (so it can serve that household's own-sale rung).
- **F4.** The shipped-table figures in Ethiopia's `CONTENTS.org` were measured before #2261
  and the keyed donors.
- **F5.** `CONTENTS.org` and the PR #2287 ledger said the W5 questionnaire was not read.  The
  reviewer read it: question 12 of the W5 post-harvest form, and the manual.

## §2 Existing machinery

| symbol | path | what it does | reuse / extend / new |
|---|---|---|---|
| `test_farm_participation._delivered` | `tests/test_farm_participation.py:571` | skip only on `FileNotFoundError` (PR #2267 review, F2) | reuse the rule |
| conftest `requires_s3` + run-time net | `tests/conftest.py` | skips data tests without credentials; converts `NoCredentialsError` | unchanged: credentials are its business |
| `_extra_sale_donors` | `lsms_library/crop_valuation.py` | reads the section 12 donors by key | extend (F2 warning) |
| `DonorOverlapError`, `DonorDerivationMissingError` | same | refusals | sibling warning class added |
| `s2_ethcf.py` / `s2_eth.py` | `$S2/scripts-cdb/` | the design's per-kg hold-out (leave-own-household-out, within x1.25) | re-run at the head for F4 |

## §3 Definitions in force

- "Skip only when a source is not held": `get_dataframe` raises `FileNotFoundError` for a
  source it cannot fetch; a failed wave script is `CalledProcessError` and must fail
  (`test_farm_participation._delivered`'s docstring).
- Section 12 donors: rows whose `Derivation` carries
  `Ethiopia::crop_production::sect12-sale-period` (PR #2287 ledger §12, B1).

## §4 Invariants

- A warning raised inside `_extra_sale_donors`'s `catch_warnings(record=True)` block would be
  counted in `read_warnings` and never reach the caller: the F2 warning is issued after it.
- No served use is of a crop its household sold in section 12
  (`ethiopia._attach_sect12_sales`), so the own-sale rung via a section 12 sale is reachable
  only in a unit test (review F3).

## §5 Reuse decision

| need | decision | reason |
|---|---|---|
| narrow skip | reuse `_delivered`'s rule as a context manager `_held` | several sites make two calls |
| missing-donor signal | new `DonorSalesMissingWarning(UserWarning)` | not an error: a wave can genuinely have no outside sales |
| F4 hold-out | re-run the design's scripts | the CONTENTS caveat cites the design's measure |

## §6 Open questions

None.  Rulings in force: PR #2287 ledger §§9-12.

---

## §7 Build (filled as the work lands)

(pending)
