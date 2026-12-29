# Prior-Art Ledger — #2095 Uganda income household keys

Search used the ripgrep and git floor. Line references use 60ea6d443.

## §1 Task

Check the household key on both complete country inputs to Uganda's derived
`income`. Exercise a wave script with no `t`, its legacy Make fallback, two
public callers, and a subsequent read from a fresh country parquet.

## §2 Existing machinery

| Symbol | Location | Decision and tests |
|---|---|---|
| `earnings_for_wave`, enterprise script | `Uganda/_/uganda.py:6838`, `Uganda/2019-20/_/enterprise_income.py:14` | Keep the physical wave layouts in `tests/fixtures/uganda_baseline.json`. |
| `map_index`, `id_walk` | `local_tools.py:5430,5125`, `tests/test_id_walk.py` | Reuse the framework's one-pass walk in unknown state. The older `Uganda/_/uganda.py:2085` lacks its mixed-key check. |
| `check_adding_t`, `read_output`, `normalize_wave_frame` | `country.py:3285,9773,9333` | Compare primary and legacy ordering. See `tests/test_gh1748_lost_wave.py` for concurrent eviction and shared-folder guards. |
| `Country.updated_ids` | `country.py:12009`, `Uganda/_/panel_ids.py:304` | Reuse the same wave maps as the materializer. See the #1245 and #2425 ledgers. |
| `income_sources` and household sum | `Uganda/_/income.py:14–56` | Keep #772 and #1062 arithmetic and cache ownership. See `tests/test_gh772_uganda_earnings_shape.py` and `tests/test_gh1062_uganda_sibling_writes.py`. |

## §3 Definitions and conventions in force

- `STANDING.md` §3, `CLAUDE.md:985–993`, and `Uganda/_/data_scheme.yml:3–5,132–135,188–194` define the country grain and dependencies.
- `Uganda/_/CONTENTS.org:2978–2993,3161–3178,10007–10014,10109–10141` records the union, operand authority and later #2182 definitions.

## §4 Invariants and assumptions

- Inherit `STANDING.md` §4 and `1062-uganda-sibling-writes.md` §4. Read both pre-finalize country files after all-wave materialization. Only the requested output may be written.
- Preserve `1288-uganda-income-input-closure.md` §4. A current hash and wave manifest alone cannot certify that `i` was walked. At `local_tools.py:5205` even an input lacking `t` receives the conversion flag.
- Keep all raw amounts, duplicate activity aggregation, one-source households and exact-zero exclusion. Leave the approved reference, maps, geography and interview dates alone.

## §5 Reuse decision

Check each operand independently with `local_tools.id_walk` before combining
keys. Never walk the mixed sum as a repair. Compare complete keyed rows and
distinct household joins to wave and country rosters. Keep any shared loader
proposal outside this country change.

## §6 Open questions for the human

The framework owner decides how broadly to change legacy wave handling,
especially when several visits share a folder. No new estimator is needed.

### Phase 3 — verification

- `income.py` operand walk — OK (§§2–5). Either sibling may be raw. The
  tests compare exact grouped values across waves with repeated activities,
  single-source households, a zero sum and a target that itself moves.
  Missing visits, a detectable mixture and a chain with no evidence of its
  state are refused before the sole write.
- The legacy loader — CONTRADICTION (§4). With the Uganda Makefile unchanged,
  an invented producer that left no output once exposed the fallback. A peer
  published a correct file, then the waiting caller took the changed wave
  before the country file and overwrote the latter with raw keys. Checking
  both operands protects income but cannot repair that sibling publication.
