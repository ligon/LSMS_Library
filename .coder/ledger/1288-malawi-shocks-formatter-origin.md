# Prior-art ledger - #1288 Malawi shocks formatter origin

Search tier: ripgrep and exact Git objects. Inherits [STANDING.md](STANDING.md).

## §1 Task

The stock Malawi Wave YAML routes must execute the bytes of their declared
country-directory shock formatter, including 2024-25's separate Wave hook.
Do not write a new Wave generation using an imported previous generation.

## §2 Existing machinery

| Existing path | Use |
| --- | --- |
| `country.py::Wave._input_hash` and `Country._table_cache_hash` | Already hash the country build Python source and sidecars. No new hash selector needed. |
| `local_tools.get_formatting_functions` | Loads ordinary Country and Wave formatters and selects callables. Keep the existing namespace names. |
| `Malawi/_/malawi_shocks.py::experienced_shocks` | Keep this exact Module U / AB scientific rule and its input shape. |
| `Malawi/2024-25/_/mapping.py::shocks` | IHS6 wins refresh duplicates only after the Panel cover and both grids verify. Apply the same rule afterward. |
| `tests/test_gh1834_unranked_shocks.py`, `tests/test_gh1275_malawi_shocks.py` | Existing stock route, occurrence, rank and cover controls using invented data. |

## §3 Definitions

Malawi `_/CONTENTS.org` section `shocks-every-experienced` defines the
recorded occurrence answer and rank, and documents the additional 2024-25
grid test. Keep the canonical `lsms_library/data_info.yml` columns and
the per-wave source distinction. No source or numeric policy change.

## §4 Invariants and reproduction

The previous absolute module import reused one process-global
`malawi_shocks` object for different declared paths and after an equal-size
edit of the same path with its mtime restored. A separate clean process
ran the changed source. The direct diagnostic used a rank number only as
an invented distinguishable marker, with no bytecode and no survey input.
The same cause independently affected Tanzania public Country caching.

Keep Malawi's original formatter callback names and per-wave table ownership.
Don't reload or remove arbitrary Python modules, read sources on warm
answers, or modify the declared links, reserve identifiers, unit, row
selection, overlap, key or null rules.

## §5 Reuse decision

Reuse the private declared leaf loader and the exact existing helper. Point
the country hook and the IHS6/IHPS Wave hook to the sibling source they
already mean to use. The 2024-25 Wave retains its existing imports for other
functions. No general hot-reload contract is implied.

## §6 Open questions

No scientific decision is needed for this scoped fix. Other separately
imported local helpers and existing native artifacts are not certified by
the generated tests.

### Phase 3

The two stock adapters are anchored on §§2-5. Run the focused generation
tests and the previous occurrence/rank and 2024-25 grid controls together.
