# Prior-Art Ledger — sweep-crop-disposition-20261221 (GH #2015, #2125; #2108 next)

> Per-task ledger. Inherits `STANDING.md`; cites `CLAUDE.md`,
> `lsms_library/data_info.yml` and the design ledger
> `.coder/ledger/crop-disposition-note-20261221.md` rather than re-copying them.
> Edit in place; git history is the journal.

**Search tier used:** ripgrep + git (floor). The gitnexus MCP server failed to
connect this session (CONNECTION_CLOSED); no index was consulted. Blast radius was
swept with `rg` over `lsms_library/` and the three countries' `_/` trees.

## §1 Task, restated
Build the cross-country table `crop_disposition` designed in
`SkunkWorks/crop_disposition.org`, under the maintainer's rulings of 2026-12-21:
one long table, one row per source record and per use the instrument asks of it,
`u` and `condition` as COLUMNS, a `Response` column (reported / gate-no / gate-yes-blank
/ coded / blank / contradicts-gate), "No" served as `Quantity` 0, sold rows included
with an identity test against `crop_production`'s sales. First PR: EHCVM-2 (Mali and
Burkina Faso 2021-22 `s16d`, #2015) and Ethiopia section 11 (#2125). Uganda (#2108)
is the second PR; EHCVM 2018-19 is unruled and not built.

## §2 Existing machinery (this task's area)
The design ledger's §2 table stands (`crop-disposition-note-20261221.md`). Added or
leaned on here:

| symbol | path | what it does | reuse / extend / new |
|--------|------|--------------|----------------------|
| `mali.ehcvm_household_ids`, `ehcvm_crop_labels`, `ehcvm_unit_labels`, `ehcvm_crop_sold_conditions`, `ehcvm_crop_condition_labels` | `countries/Mali/_/mali.py` | crop_production's s16d decoders (id, crop, unit, state) | reuse by reference, bound from the wave `mapping.py`'s existing `get_formatting_functions` namespace |
| Burkina `_raw_crop_frames`, `_served_units`, `_s16d_quantity`, `_s16d_coded`, `CROP_CODES_FROM_TEXT` | `countries/Burkina_Faso/2021-22/_/mapping.py` | crop_production's s16d records (repeats and 1,164 placeholders out), units, 9999 mask, code-from-text labels | reuse by reference |
| Burkina script-local `_fold_table` / `_conditions` | `countries/Burkina_Faso/2021-22/_/crop_production.py` | the state fold, strictly | re-stated as `mapping._disposition_states` (a script is not importable); same table, same `ehcvm.crop_condition_codes` |
| YAML `df_edit` hook dispatch | `country.py` `Wave.grab_data.get_data` | a callable named after the table runs on the grabber frame inside `build_context` | reuse: no Makefile rule, so no Independent Wave Leaves pin moves |
| nested `file:` keys | `local_tools._collect_file_paths_from_block` | every `file:` in a block is hashed (Mali `unit_weights:` precedent) | reuse: Burkina's `crop_lines: file: Panel/s16c...` |
| `ehcvm.py` | `lsms_library/ehcvm.py` | shared EHCVM code | NOT edited: eight countries import it |

## §3 Definitions & conventions in force
- `plot_id` `Farm-level` (structural), `production_obs` `unresolved_observation`,
  `season` `unknown_season`: `data_info.yml` Index Info `missing_level_sentinels`.
- `condition` vocabulary: `data_info.yml` Columns crop_production `condition`
  (`&crop_condition_vocabulary`, aliased by `crop_disposition.condition`).
- `u` is an open vocabulary: `data_info.yml` top, `u:` note.
- Derived values and their keys: `CLAUDE.md` "Derived Values".
- A failure must not read as absence: `CLAUDE.md` (hence `CropDispositionError(Exception)`).
- Missing-value codes: `CLAUDE.md` "Missing-value codes"; Mali and Burkina `s16d` state
  fields are tier A `role: keep`, nothing decoded; Burkina's 9999 is masked by its own
  `S16D_CODES` (ruling 2026-12-01, GH #1722).

## §4 Invariants & assumptions
- EHCVM-2 `s16d` is one record per (household, crop), no plot.
- The `sold` rows ARE crop_production's sales: I3 (design note §4).
- No `coded`, `gate-yes-blank` or `blank` row has a non-NA `Quantity` (I4).
- Every callable bound in a wave `mapping.py` is a formatter by name: the hooks import
  modules (`import lsms_library.crop_disposition as _crop_disposition`), never functions.
- mali.py resolves its categorical tables relative to the working directory, so the Mali
  hook runs its decoders inside `contextlib.chdir(<wave>/_)`, as the script does.

## §5 Reuse decision
| quantity | decision | reason |
|----------|----------|--------|
| the long frame, `Response`, gate logic | new, `lsms_library/crop_disposition.py` | no existing builder serves uses as rows; a new module keeps the fingerprint to the participating countries |
| ids, crop labels, units, 9999 mask, record filter | reuse (country decoders) | the two tables must decode a record alike, or I3 fails |
| Burkina state fold | restated (two lines) | the original lives in a script |
| Burkina crop label of codes 55/58/64 | reuse `derive_crop_code_label`; new key `Burkina_Faso::crop_disposition::crop-code-from-roster-text` | a derived value carries its table's key |

## §6 Open questions for the human
(filled below as the build measures them)

---
### Measurements
(filled below)
