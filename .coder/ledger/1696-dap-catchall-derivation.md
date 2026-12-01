# Prior-Art Ledger — 1696 item 1: DAP catch-all nitrogen basis as a recorded derivation

> Per-task ledger. Inherits `STANDING.md` (§0 baseline), `CLAUDE.md` and
> `lsms_library/data_info.yml`. Anchors at `44a92158d`.

**Search tier used:** ripgrep + git floor (gitnexus not used).

## §1 Task, restated
Issue 1696 item 1 only (the parcel item 2 is a separate task). Ruling
(@ligon, 2026-12-01): keep the pure-DAP 0.18 N treatment of EHCVM s16b
code 6 `DAP et autres engrais inorganiques`. Where a country `harmonize_input`
already relabels it `DAP` (Benin, Burkina Faso 2018-19, Cote d'Ivoire, Niger,
Senegal 2018-19, Togo) the relabel stays and nothing about those cells
changes. Where the build keeps the literal label (Mali 2018-19 and 2021-22;
Burkina Faso and Senegal 2021-22), the served `plot_inputs.input` label stays
literal, and the read-time transformation `nitrogen_kg` (and through it
`fertilizer_rate`) applies the 0.18 share "as a documented derivation": the
share is cited at its `_NITROGEN_CONTENT` entry and every call records the rows
and kg N that rest on the assumed share. No served table, label or build
fingerprint changes.

## §2 Existing machinery (this task's area)

| symbol | path:line | what it does | tested? | reuse / extend / new |
|--------|-----------|--------------|---------|----------------------|
| `_NITROGEN_CONTENT` | `lsms_library/transformations.py:6826` | label key -> kg N / kg product; cited blend keys NPS / D Compound / NPK 23:21:0+4S / NPK 15-15-15 (`:6849`) | `tests/test_867_nitrogen_content.py`, `tests/test_niger_npk_grade.py` | extend: one cited key |
| `_normalise_input_label` | `transformations.py:6900` | exact candidates: label, minus/plus ` fertilizer` | test_867, test_863 | reuse unchanged (no fuzzy match) |
| `_nitrogen_shares` | `transformations.py:6940` | label -> share + `nitrogen_input_match` tally | test_867, test_niger_npk_grade, AST-extracted by `tests/test_mali_1483_header_adapter_20261110.py:515` | reuse unchanged (signature pinned by the #1190 source-baseline test, `tests/test_gh1190_selected_farm_carrier.py:417`) |
| `_warn_nitrogen_coverage` / `NutrientCoverageWarning` | `transformations.py:6978` / `:6773` | names unmatched fertilizer-shaped labels | test_867 | reuse; the literal label now matches, so it is no longer named as a gap |
| `nitrogen_kg` | `transformations.py:7059` | unit->kg x share, sum per plot; `attrs['nitrogen_input_match']` at `:7208` | many (list in §4) | extend: one conditional attrs record |
| `fertilizer_rate` | `transformations.py:8513` | N or product rate; product basis = `{k: 1.0 for k in _NITROGEN_CONTENT}` (`:8649`) | test_gh1160, test_gh1485, test_gh1110 | extend: carry the record on the N basis only |
| `harvest_kg` attrs forward | `transformations.py:6170` | forwards `attrs['derivations']` only when the input has it | yes | precedent for conditional presence + forwarding |
| `unknown_plot_excluded` attrs | `transformations.py:6172` | `{'rows', 'rows_with_kg', 'kg'}` tally | yes | precedent for field names |
| derivation registry / `BASES` | `lsms_library/derivations.py:137-143`; `lsms_library/derivations.yml` | served-table `Derivation` column + registry; `modelling-choice` names a choice no document supplies, with `evidence` citing the ruling | `tests/test_derivations.py` | reuse VOCABULARY only (basis/evidence); not a registry entry |
| read-time derived convention | `docs/guide/derivations.md:372` | "Read-time derived tables carry the summary, not the column." | pinned by test_ghanalss_12b | follow: attrs summary, no column |
| literal-label builders | Mali `countries/Mali/_/s16b_header_adapter.py:201`; Burkina `countries/Burkina_Faso/_/s16b_2021.py:123-124`; Senegal `countries/Senegal/_/s16b_2021.py:160-161` | keep code 6 literal in `input` | Mali/BF/Senegal 1483 tests | unchanged |
| relabel rows | `harmonize_input` in Benin `:225`, Burkina `:791`, CIV `:193`, Niger `:1102`, Senegal `:706`, Togo `:150` (`categorical_mapping.org`) | code 6 -> `DAP` | per-country | unchanged |

Served labels measured (private pickles of `plot_inputs` built at `633cb9e1`,
counts only): Burkina Faso 2021-22 serves `input = 'DAP et autres engrais
inorganiques'` on exactly its `s16bq01 == 6` rows; Mali 2018-19 and 2021-22
serve it on exactly their `input_code_native == 6` rows, with `Input_native`
the same literal. Burkina's own `harmonize_input` row does NOT relabel it at
read time: `_apply_categorical_mappings` dispatches on table name == column
name (`country.py:3991`), and the table is `harmonize_input`, not `input`.
Senegal 2021-22 (no pickle) sets `input = Input_native` on code 6
(`s16b_2021.py:160-161`), the same literal.

## §3 Definitions & conventions in force
- Derived values precept: `CLAUDE.md` "Derived Values (2026-09-11)";
  `lsms_library/derivations.py` module docstring; `docs/guide/derivations.md`.
  A transformation output is a read-time derived table: summary, not column
  (`docs/guide/derivations.md:372`).
- Basis vocabulary: `derivations.BASES` (`derivations.py:137`), `modelling-choice`
  for an assumption no document supplies; the framework registry pairs it with
  an `evidence` line citing the ruling (`lsms_library/derivations.yml`).
- Nitrogen matching is exact after normalisation (`transformations.py:6900`
  docstring; `nitrogen_kg` Notes).
- Cache: `CLAUDE.md` "Cache Behavior" -- build fingerprints are closures of
  `@build_transform` callables and scripts' framework imports
  (`_build_registry.py:620`, `:640`); `CONTENTS.org` is excluded as docs.

## §4 Invariants & assumptions
- `_nitrogen_shares` keeps its `(share, tally)` return: the #1190 baseline test
  execs the pinned old `nitrogen_kg` body against current helpers
  (`tests/test_gh1190_selected_farm_carrier.py:417-429`) and compares attrs
  exactly; so a new attrs key must be ABSENT on frames without the catch-all.
- `nitrogen_input_match` keys unchanged (dict-equality tests:
  `tests/test_mali_input_use_flags.py:106`, `tests/test_gh1159_pooled_reducers.py:183`).
- `fertilizer_rate` output attrs are `{}` today (`tests/test_gh1485_fertilizer_wave_disclosure.py:58`);
  must stay `{}` without the catch-all.
- Senegal pin: the literal label must not normalise to `dap`
  (`tests/test_senegal_1483_s16b.py:598`). Holds: it gets its own key.
- Mali pin `test_full_dap_catchall_does_not_match_current_production_nutrient_share`
  (`tests/test_mali_1483_header_adapter_20261110.py:515`) encodes the PRE-ruling
  hold ("reserved #1483/#1445"); the 2026-12-01 ruling reverses it, so it is
  re-pinned to the ruling, not deleted.
- Guinea-Bissau's Portuguese twin `DAP e outros adubos inorgânicos` is out of
  this task's scope; it stays unmatched (`tests/test_gnb_2018_input_labels.py:38-40,104`).
- No `@build_transform` closure or country script reaches `nitrogen_kg`,
  `fertilizer_rate` or `_NITROGEN_CONTENT` (grep: no import outside
  `transformations.py`); expected fingerprint movement nil, to be measured.

## §5 Reuse decision

| quantity | decision | reason |
|----------|----------|--------|
| 0.18 share for the literal label | extend `_NITROGEN_CONTENT` with an exact key, cited | the #1106 / #1445 pattern: a label-specific key, no country axis; exact matching preserved; product basis of `fertilizer_rate` follows automatically from the keys |
| record of the assumption | new `_ASSUMED_NITROGEN_SHARES` + conditional `attrs['nitrogen_assumed_share']` | read-time summary convention; field names after `unknown_plot_excluded`; basis/evidence after `derivations.BASES` / `derivations.yml`; conditional presence after the `harvest_kg` `derivations` forward, and because the #1190 exact-attrs pin and "nothing else may change" forbid a new key on other frames |
| record on `fertilizer_rate` | forward on `nutrient='N'` only | the rate's numerator rests on the share; the product basis applies no share (1.0 is product mass, not an assumption) |
| relabelling countries | unchanged | ruling: the relabel stays; open question reported |

## §6 Open questions for the human
- Should the six relabelling countries move to literal-label-plus-derivation?
  (Their `DAP` rows rest on the same assumption but cannot be recorded, since
  the relabel erased the bucket identity.) Blocks nothing here.
- Guinea-Bissau `DAP e outros adubos inorgânicos` (#1107 said it waits on
  1696): give it the same recorded share? Not in this task's grant.

---
### Phase 3 — verification
- `_NITROGEN_CONTENT['dap et autres engrais inorganiques'] = 0.18`
  (`transformations.py:6870`) — OK (anchored on §2 `_NITROGEN_CONTENT`, §5):
  an exact key with its citation, as the #1106 / #1445 keys; equals the `dap`
  share by test; no normalisation change, so no other label resolves to it
  (near-miss and Guinea-Bissau labels pinned unmatched).
- `_ASSUMED_NITROGEN_SHARES` (`:6884`) — OK (§3 basis vocabulary): `basis` is
  in `derivations.BASES` (`modelling-choice`) with the ruling as `evidence`,
  the `lsms_library/derivations.yml` form; not a registry entry, because the
  output is a read-time derived table (§3, `docs/guide/derivations.md:372`).
- `_assumed_nitrogen_record` (`:7022`) — OK (§4 `_nitrogen_shares` pinned):
  repeats `_nitrogen_shares`' one-line key resolution instead of changing that
  helper, because the Mali adapter test AST-extracts `_nitrogen_shares` with
  only `_normalise_input_label` in scope and the #1190 baseline test execs the
  old `nitrogen_kg` body against it. Field names after `unknown_plot_excluded`.
- `nitrogen_kg` record (`:7310`, `:7327`) — OK (§4 #1190 exact-attrs pin):
  attached only when non-empty, so every result without the literal label,
  the six relabelling countries included, keeps exactly its attrs.
- `fertilizer_rate` forward (`:8781`, `:8905`) — OK (§2 `harvest_kg`
  `derivations` forward): N basis only; the product basis applies share 1.0,
  which is product mass, so nothing is recorded and `attrs == {}` holds.
- Re-pinned `test_full_dap_catchall_..._own_literal_key` — OK (§4): the
  pre-ruling hold it encoded is reversed by the 2026-12-01 ruling; the
  re-pin keeps its "never normalises to pure DAP" half.
