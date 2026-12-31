# Prior-art ledger for #2800 · GhanaSPS sales audit

## §1 Task

Keep the #2071 guard on all nine original GhanaSPS builds while allowing
unrelated, intentional changes to their dependencies. Make the isolation
test run in the ordinary suite without the sales microdata.

## §2 Existing machinery

- `tests/test_gh2071_ghanasps_crop_sales.py` at `479078593`, lines 317–340,
  checks imports in the country and wave code and examines each build
  closure. Keep that check. Lines 348–359 and 506–509 compare current
  country keys with historical values from `c14d09e0b`. All nine agree
  on development and all nine differ on `7dde2d31d` (#2756). The held
  check was the sole failure in data shard 2 of run 52881950318.
- `tests/conftest.py` defines `fresh_process_fingerprints` to align a
  worker with an independent interpreter. `test_gh1966_subprocess_key_fixture.py`
  checks that it is used. The existing reference pattern is #1966.
- `Country._table_cache_hash` uses the declared configuration and
  `_build_registry.build_transforms_fingerprint`. Both the #1742
  extraction change and the #2748 shared build change independently
  move all nine historical keys. Their effects are unrelated to #2071.
  The cache key tests need no raw data. A search of the suite found the
  historical GhanaSPS key dictionary only in this test module.

## §3 Definitions

See `STANDING.md` §3, the ledger for #2071 §§3–4 and GhanaSPS
`_/CONTENTS.org` under “Pre-addition Section 4O channel audit”. The
nine buyer channels can have different units. The private audit reads
those channels separately. The combined table cannot supply a sale unit
from harvest mass alone. No channel, screen or serving rule changes.

## §4 Invariants

See `STANDING.md` §4. Keep all nine table names, the real wave list and
the existing import/closure guard. A control interpreter must use the
same checkout, calculate each key without the audit and check again
after calculating the keys that the audit was never loaded. The test
worker imports the audit explicitly and uses fresh fingerprints.

## §5 Reuse

Compare the current build keys and the global transform fingerprint in
the two processes. Check the key shape as well as equality. Use the
normal registration API to inject an audit dependency in a private
negative control. Do not add a production switch or change any serving
code. Keep the held-data calculations and their checks.

## §6 Decisions

None. A change to the GhanaSPS build inputs is reported by its own PR.
This check asks whether opting into the sales audit moves those keys.
