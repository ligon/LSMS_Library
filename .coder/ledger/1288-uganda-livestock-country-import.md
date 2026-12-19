# Prior-art ledger - Uganda livestock declared country import (#1288)

Search tier: ripgrep and exact Git objects. Inherits [STANDING.md](STANDING.md).

## §1 Task

The direct livestock Wave scripts import `uganda` by name, even though the
selected country source is independently part of the input keys. Verify
that the script honors the declared bytes rather than timestamp bytecode
before publishing under a changed key.

## §2 Existing machinery

| Existing component | Reuse |
| --- | --- |
| `Wave._input_hash` and `Country._table_cache_hash` | Actual Wave and Country keys on an unchanged managed path. |
| `local_tools._exec_declared_source_module` | Execute the exact already-declared `.py` source with the real spec, bypass timestamp bytecode without a new importer. |
| `Uganda/_/uganda.py:livestock_for_wave`, `LIVESTOCK_COLMAPS` | Keep existing scientific and wave-specific meanings, grouping and dtype behavior. |
| `tests/test_gh1288_uganda_nested_source_modules.py` | Same-size and same-mtime timestamp-bytecode protocol with an independent fresh-cold oracle. |

## §3 Definition and country exceptions

Uganda `_/CONTENTS.org` distinguishes 2009-10 and 2010-11 sell-one-today
`ValuePerAnimal` from 2011-12 onward's average per head sold. The 2010-11
6B code overrides remain 17/21 Goats and 19/20 Sheep. All seven registered
stock leaf scripts are distinct from the intentionally unwired 2005-06
visit. Canonical `(t, i, animal)` for these results does not require Sample.

## §4 Invariants and reuse decision

Resolve the same declared country module from the exact wave script path
and use the existing declared-source executor. Preserve the role columns,
positive-head and species rules, opt-in and default API paths, the actual
Make invocation and existing output attributes. No new import hook,
process environment policy, cache eviction or schema changes. Other
`from uganda` producers and the explicit Country compiler's final ID walk
remain separate unless independently exercised. The temporary 2009-10
Goats-to-Sheep marker applies only to invented test data.
