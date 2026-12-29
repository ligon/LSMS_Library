# Distinguish missing configuration from an unfinished read (#2624, #2625)

The search used ripgrep and Git history from `2b12346ce6`, with the
shared baseline in [STANDING](STANDING.md).

## §1 Task

Keep the existing provider list and all data. A Country can prove that a
declared table has no producer. A Wave can find no Makefile while its
Country still has a wave script to try. Report the outcome at the level
which knows it.

## §2 Existing machinery

| Location in the base | Role | Existing checks |
|---|---|---|
| `country.py:7182`, `Country._report_rebuild` | Stores the destination, attempted coverage and input hash. Repeated real attempts diagnose cache trouble. | #920, #1935, #1045 |
| `country.py:9978–10002`, `load_from_waves` | Proves an all-wave request has no wiring after checking legacy producers and individual materialization stages. Uncertain probes retain the original route. | #381 |
| `country.py:3664`, `Wave.grab_data` | Returns a missing probe when the script has no fresh artifact and the Makefile is absent. | #1039, #1078 |
| `country.py:10064–10128,10325–10364` | Primary getters may run in parallel. The ordered parent can run the wave script after they join. | #1590, #1748, #2079 |
| `feature.py`, `Feature` | Keeps successful countries and announces failures of a declared provider. | #492 |

## §3 Definitions

Use STANDING §§3–4 and the #381 terminal error. See Nepal's
`_/CONTENTS.org` opening source note. A country can declare a table and
lack both a configured wave producer and a country builder. Neither a
missing raw file nor `data_available` alone proves this.
Albania's country notes describe the 2002–05 geography changes. Pakistan's
notes document the 300 covered clusters out of 301. Preserve both countries'
existing gaps.

## §4 Invariants

Keep the #920 repeat warning for genuine retries. Preserve the #1935
destination key, the #1045 date scope and any newer nested attempt. Keep
the invocation and return shape for direct Wave callers, including callers
asking for the private origin. Preserve strict crop paths, lost-wave checks,
script exits, all other warnings, provider inventory and worker order.

## §5 Reuse decision

- Reuse the existing proof of no configured producer. A second early
  `make -n` could change which inspection succeeds or fails. Return a
  callback bound to the attempted rebuild and withdraw only that entry
  if the proof succeeds. Restore any prior attempt on that key.
- Record the pending parent fallback for the exact Wave and table in the
  getter's execution context. Reset in `finally`. At the missing Makefile
  branch require a regular wave script before logging a debug message.
  Direct Wave calls can request `_with_origin` too, so the return format
  cannot identify a parent. The parent retains all execution and validation.
- `Country._market_lookup` has a separate #1440 probe. Carry its warning
  to the result of the country fallback. Preserve it if that loader
  returns no data. A loader exception reaches the caller unchanged.
  The ordinary successful country load and the cold market call each
  have their own check, as do direct Wave calls and failed loads.
- Keep both builders in the build fingerprint. This changes cache keys for
  every country table. Do a fresh corpus build before integration.

## §6 Maintainer decisions

On 29 December 2026 the maintainer authorized both diagnostics together
and required a full rebuild. No acquisition, source edit or cache removal
is needed.

### Phase 3 — verification

- `_report_rebuild` and the two descents use the #381 proof (§§2–5).
  The synthetic tests distinguish missing configuration from a broken
  hook, an uncertain probe and an individual configured stage.
- `Wave.grab_data` and the primary getter preserve the ordered fallback
  (§§2–5). The synthetic tests cover both backends, forced reads, direct
  requests, a script that fails and a directory with neither producer.
- In an isolated comparison of the prototype with the base, consecutive
  reads kept 120 India, 1,827 Albania and 300 Pakistan clusters. Both
  reads still reported Nepal as unavailable. Neither reported a spurious
  repeat. The five cold Makefile messages disappeared. Check the final
  revision and full corpus in the PR verification record.
