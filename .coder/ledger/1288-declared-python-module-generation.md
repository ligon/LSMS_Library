# Prior-art ledger - #1288 current declared Python modules

Search tier: ripgrep and exact Git objects. Inherits [STANDING.md](STANDING.md).

## §1 Task

The standard loader for Country and Wave formatting source and the
Country wave-metadata authority must execute the declared Python source.
Timestamp-valid bytecode must not determine a different generation from
the inputs the current cache keys name.

## §2 Existing machinery

| Existing component | Reuse |
| --- | --- |
| `lsms_library/local_tools.py::get_formatting_functions` | Preserve spec construction and callable collection for the exact named module. |
| `lsms_library/country.py::Country.waves` | Preserve module-over-YAML-over-folder precedence and the existing `wave_folder_map` object contract. |
| `Wave._input_hash` and `Country._table_cache_hash` | Already fold trusted formatter file contents and their callable dependencies. Existing beginning/end checks remain. |
| `lsms_library/_formatting_leaf.py::load_callable` | A related direct-leaf source binding. Common Python compilation semantics, but unlike a pure leaf, ordinary formatter/metadata module execution must still run for every fresh module instance. |
| `tests/test_gh1520_wave_folder_map.py` and country `_/CONTENTS.org` | Verify published logical/physical metadata authority without new scientific assumptions. |

## §3 Definitions

Use the stock Python module loader contract and existing folder
resolution, not a new registry. Tanzania retains its exact UPD
multi-round folder, distinct recent physical producers and WAITING
back-casting documented in its country notes. Numerical markers in
regressions are invented and only appear in private fixture copies.

## §4 Invariants

Preserve module attributes (`__file__`, `__name__`, `__package__`,
`__spec__`), execute top-level code as before, and leave nonstandard
import loaders on their own execution path. Do not infer a stable
source generation from only mtime and size, delete user bytecode, or
change ambient normal imports. No changes to survey sources, reports
or scientific formatter bodies.

## §5 Reuse decision

Keep `module_from_spec`, and let the ordinary `SourceFileLoader` supply
the declared bytes. Cache Python code only, keyed by origin and exact
bytes. Do not reuse a mutable executed module or globals. Use the same
helper for Country and Wave formatting and Country wave inventory.

## §6 Open questions

No scientific decision is needed. Nested or independently imported
helpers, custom routes, and overlapping source edits during a build
remain separate. This is not a general reload contract.

### Phase 3 verification

Verify a still-present stale timestamp file with an equal-size and
mtime-preserving edit, true Country wave selection, generated ordinary
Wave/Country output and existing metadata/API/owner regressions.
