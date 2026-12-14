# Prior-Art Ledger — GH #1975, post-0.19 review follow-up

**Base** `41b106c9f`. **Search tier** ripgrep + git, including the #1590, #1500
and #1226 ledgers. No local GitNexus index.

## §1 Task, restated

Check the three cold `sample()` failures in the agent guide. Document the
2018-19 `community_prices()` missing-item guard for Senegal and Guinea-Bissau.
Make the Senegal #1500 test protect the same module across Python versions.

## §2 Existing machinery

| Symbol | Base path and line | Evidence and reuse |
|---|---|---|
| `try_script`, declared getter, crosswalk loader | `lsms_library/country.py:8726,9140,8366,10904` | #1590 wave failure and manifest tests. Exercise the public API with private copies of Albania `2005/_/sample.py:32`, Burkina Faso `2014/_/mapping.py:103` and `_/updated_ids.json`. |
| `_s05_base` | Senegal and Guinea-Bissau `2018-19/_/mapping.py:488,483` respectively | Country #1226 tests and the common `lsms_library/ehcvm.py:204` rule. Each caller validates `j` before asking for `variety`. |
| `_live_hook`, neighboring file pins and module guard | `tests/test_gh1500_senegal_missing_food_unit.py:43,311,341` | Reuse top-level hook selection and SHA-256. Replace the interpreter-dependent AST serialization. |

## §3 Definitions and conventions in force

- `STANDING.md` §3, `CLAUDE.md` §Cache Behavior and the #1590 ledger §§3–4
  distinguish failed builds, successful empty waves and incomplete coverage.
- `lsms_library/data_info.yml:240,576` and the #1226 entries in Senegal
  and Guinea-Bissau `_/CONTENTS.org:939,707` define the axes and label rules.

## §4 Invariants and assumptions

- Per `STANDING.md` §4, keep production sources and build inputs unchanged.
  Use serial cold roots and private faults. Albania lacks a country Makefile.
  Burkina Faso's 2014 sample includes 389 food-only households (#1464).
- Senegal matches raw household labels. Guinea-Bissau bridges product 94 to
  95. Neither coalesces two priced products (#1226).
- Keep the single `U_UNKNOWN` import assertion, the food hook behavior tests,
  all other module text and the five neighboring file pins protected.

## §5 Reuse decision

| Need | Decision | Reason |
|---|---|---|
| Failure semantics | Reuse the #1590 and #1226 paths | Only the guides need correction. |
| #1500 pin | Extend the source checks at line 311 | Use AST positions to exclude just the one food hook, then hash the surrounding source including imports. |

## §6 Open questions for the human

None. No change to survey policy, interfaces or cached results.

### Phase 3 — verification

- **Agent guide — OK (§§2–4).** On serial cold `sample()` builds, exiting
  before Albania 2005 wrote its parquet raised `CalledProcessError` after
  the Makefile warning. Burkina Faso's 2014 hook raised `AttributeError`.
  Malformed and undecodable crosswalks raised `JSONDecodeError` and
  `UnicodeDecodeError` twice on the same object. Restoring the private
  copy recovered all 28,213 rows in both cases. Albania served 21,357
  rows on success, including 3,840 in 2005.
- **Both #1226 entries — OK (§§2–4).** Setting one mapped `j` to NA
  triggered the documented `ValueError`. Cold `community_prices()` raised
  `CalledProcessError` through Make in Senegal and `try_script` in
  Guinea-Bissau. Healthy calls served 126,624 and 80,202 rows respectively.
  The helper's four callers follow #1226 and merge `960eb92bb`.
- **Private controls — OK (§4).** All six faults left the country parquet
  absent. Healthy cold and warm frames were equal within each run. The
  four healthy row and index checksums and all failure types matched
  across both base routes (no DVC stage and DVC fallback) and the edited
  checkout (no stage). Only generated country copies had injected faults.
- **#1500 source guard — OK (§§2, 4–5).** The original guard passed on
  Python 3.11.6 (`b4b2dd5b…`) and failed on 3.12.15 (`fcd312d0…`).
  Running the guard alone with the standard library now gives `ddb49bdc…`
  on both. Twelve controls per interpreter included protected imports
  and functions, duplicate and missing hooks, a permitted hook body edit
  and CRLF input. Comments and spacing outside the hook are now pinned.
- **Checks.** Python 3.11.6 passed 108 #1500/#1590 tests and 50 #1226
  tests (both country modules, shared rule and their two wiring cases).
  `make api-audit` and `git diff --check` passed.
