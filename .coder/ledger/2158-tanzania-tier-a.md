# Prior-Art Ledger — Tanzania labelled missing values (#2158)

**Search tier used** — ripgrep and git, development at `5d46293a5`.
Read the Tanzania country notes including the open items and their logs.

## §1 Task, restated

Regenerate Tanzania's Tier A file for the sources added by #2127. Measure
the direct read effect separately from the cold results of every Tanzania
Country table. Limit the change to the generated file and documentation.

## §2 Existing machinery

| Symbol | File | Role and checks | Decision |
|---|---|---|---|
| `country_table`, `main` | `scripts/generate_missing_codes.py:65,95` | Scan tracked source dictionaries and call the serializer and loader | Reuse |
| `classify_dictionary`, `load_tier_a`, `dump_tier_a`, `decode` | `lsms_library/missing_codes.py:195–221,322,346,898` | Apply the labelled-code rule, tested in `tests/test_missing_codes.py` and `tests/test_gh1983_review_fixes.py` | Reuse |
| `_read_pinned`, `WaveSources.read` | `lsms_library/source_access.py:232,392–398` | Native reads preserve original codes even for numeric columns | Reuse |
| `Wave._input_hash` | `lsms_library/country.py:2603` | Include country-specific missing-code files in cache fingerprints | Verify scope |

## §3 Definitions and conventions in force

- `STANDING.md` §3, `AGENTS.md` lines 641–652, `docs/guide/missing-codes.md`.
- `1983-missing-codes.md` lines 1569–1578 and 1777–1784. The maintainer's
  December 17 decision applies to any labelled code and numeric answers.
  The classifier decodes a variable only when every label is nonresponse.
- `Tanzania/_/CONTENTS.org` sections on #2161, #2119 and #1983. Keep
  separate decisions on plausible heights, ages and date components.

## §4 Invariants and assumptions

Inherit `STANDING.md` §4. Preserve all former entries, every Tier B decision
and native derivation inputs. Distinguish a worker number from a count of
days in the same section. Keep the country-specific UPD backcasting and
the separate Refresh and Extended samples as documented under #114.
Report unavailable or unreadable files. Check the complete generated diff,
byte reproducibility, a cold comparison by index, type, cell and mask,
and cache reach outside Tanzania. Do not change fixtures or baselines.

## §5 Reuse decision

Use the unmodified generator with `--countries Tanzania --out-dir` in
an isolated root. Copy its byte-identical output. Compare raw and default
source reads with the existing reader. Acquisitions, new generation checks
in CI and wider decoder changes are outside #2158.

## §6 Open questions for the human

None. The December 17 rule and December 27 request cover this regeneration.

### Phase 3 — verification

Pending regeneration and cold comparison.
