# Prior-art ledger for GH #1287, GhanaLSS community prices

Base `60ea6d443`. Search used git and ripgrep as in AGENTS.md.
The shared ledger skill and GitNexus were unavailable. This ledger follows
`README.md`, `TEMPLATE.md` and `STANDING.md` in this directory.

## §1 Task

Require every declared GhanaLSS price wave to contribute its own output to
the country compiler. Keep the supported Make and Python routes and the
healthy concatenation. Check the Senegal plot compiler already addressed
by `6d4477c9d`.

## §2 Existing machinery

| Source at base | Reuse |
|---|---|
| `country.py:2432,8248` | `Wave.data_scheme` includes scripts and YAML. `Country._make_wave_inputs` orders and groups these declarations by managed output path. |
| `Senegal/_/plot_features.py:33-56`, `tests/test_senegal_plot_concatenator_refusal.py` | Skip an undeclared wave before reading. Name a missing declared wave and preserve read errors. |
| `country.py:2967,3061,3662,7783` and ledger `sweep-cache-20261220.md` §7.3 | Wave script targets redirect into the data root. A launch stamp binds the producer to its inputs. The Wave getter already handles stale outputs and a missing Make executable. |
| `country.py:9420,9899,10641,11577,11734`, ledgers `1288-make-failed-recipe.md`, `1288-zero-exit-freshness-repair.md` | Default fallback can reach the country script. The explicit Make backend prepares inputs privately and checks that the compiler leaves them unchanged. |
| `country.py:9968,11034,11817` | The ordinary API may publish proved subset coverage before raising LostWaveError. Managed Make stamps its verified country output and promotes it to the live cache. |
| `country.py:2862,13432`, `local_tools.py:4139` | The schema helpers identify required columns and index levels. The footer reader grades the launch or YAML evidence without stamping the file. |
| `GhanaLSS/_/Makefile:53-60`, `_/community_prices.py:23-41` | The wave recipe already uses `&&`. The compiler catches all exceptions and writes a partial country table. The country prerequisites are relative target names, while the writers redirect elsewhere. |
| `GhanaLSS/_/glss_prices.py:175-239`, `tests/test_ghanalss_community_prices.py` | Preserve native vendor rows, nullable fields and uniqueness. The existing survey tests can skip on a failed build. |

## §3 Definitions and conventions

Inherit `STANDING.md` §§3–4, `CLAUDE.md` (Cache Behavior and A Failure Must
Not Read as Absence), and `lsms_library/data_info.yml` (Index Info).
See `562-ghanalss-community-prices.md` §§3–5 and the current
`GhanaLSS/_/data_scheme.yml` community_prices entry. The global Feature
registration now includes variety, visit and obs (GH #840).

## §4 Invariants

- GhanaLSS `_/CONTENTS.org`, “Community price survey” and “2005-06:
  asked, not distributed”, and `.coder/coverage/absent_verdicts.csv:14`
  distinguish the six declarations from GLSS5. Preserve native `v` and
  `obs`, including clusters outside the household sample. Keep reported
  quantities as supplied (GH #826).
- Senegal `_/CONTENTS.org` lines 519–542 and 1539–1560 describe both EHCVM
  declarations. Its compiler retains the pre-walk parcel key. The API
  supplies household linkage and joins `v` from the sample.
- A declared output can be successfully empty (GH #1292). An absent file,
  unreadable file or failed producer cannot establish completion.
- Build inputs include country scripts and the country Makefile. Expect
  GhanaLSS cache invalidation beyond this one table.

## §5 Reuse decision

Reuse the declaration inventory, Wave production and freshness checks,
managed paths, sanctioned parquet I/O and ordered pandas concatenation.
Add country-specific failure diagnostics and synthetic regression tests.
Leave framework selection, scientific rules, crosswalks and wave sources alone.

## §6 Open questions

No scientific decision is needed for the omission guard. Survey-backed
comparisons require a separate authorized private run.

### Phase 3 — verification

- `_read_contribution` — OK (§§2–4). Uses the sanctioned reader, checks
  the open file against atomic replacement, grades freshness, and validates
  the declared shape. Direct manual runs warn on unstamped historical
  inputs. A stale stamp or unproved Make input stops the compiler.
- `community_prices.py` assembly — OK (§§2–5). Uses the same physical
  inventory as Make. Preserves the ordered concat and distinct vendor
  observations. Healthy synthetic frames at all six declarations agree
  with the base. All 18 injected read failures stop before a write.
- Make price targets and `all` — OK (§§2,4). Short and managed targets
  delegate to the Wave gate. A prepared transaction only reads its
  inputs. The two backend tests include missing Make and GLSS5 alone.
- `tests/test_ghanalss_price_concatenator_refusal.py` — OK (§§2–4).
  All 29 new cases, 11 Senegal refusal cases and 40 vocabulary checks
  passed. No skips. No country metadata or mapping changes. All 22
  GhanaLSS country keys and 154 wave-table keys changed as expected.
  Senegal's 25 country and 50 wave-table keys stayed fixed.
