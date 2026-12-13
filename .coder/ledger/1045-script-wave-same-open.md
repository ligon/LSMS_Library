# Prior-art ledger — #1045 script Wave footer bound to the decoded file

**Base:** `881d9bb0d07ea0af1f80825422c20930fcfe8063`.
**Search:** exact Git, ripgrep and call-site inspection.

## §1 Task

A script-backed Wave reader can decode an owned parquet, then replay
audit from a subsequent pathname lookup. A real cooperating hashless
eviction can cause strict date validation to return the same rows but
lose the date warning/refusal. Bind script Wave grain/date replay to the
descriptor supplying the body. Do not change which file is selected,
what is decoded, or how public legacy aggregation and Make choose inputs.

## §2 Existing machinery

- `country.py:2337–2383,2800–2839`, `Wave._fresh_script_parquet` and
  `Wave.grab_data`. Existing three-result gate, script-only Make fallback,
  already-open body reader and logical quarter filtering. GH1040 site 2
  and `test_mali_plot_inputs_script_route.py`.
- `local_tools.py:2150–2191`, `_read_parquet_with_index_policy` and
  `_read_managed_parquet_cache`. The older-cache initial payload catch
  is confined to OSError/ArrowInvalid. Same post-decode exceptions
  propagate. `test_gh1071_managed_cache_recovery.py`.
- `local_tools.py:3740–3789`, `_CountryCacheFooter`, already reads metadata
  from one opened stream and implements the two exact audit parse rules.
  `test_gh1748_country_cache_snapshot.py`.
- `country.py:10766–10779`, `_replay_wave_stamp`, applies grain and scoped
  date replay. `datetime_parse.py:310–334` keeps only matching explicit
  logical labels (or unlabelled reports) for date; grain policy unchanged.
- `country.py:344–390,5928–5955`, retained producer handoff and ordinary
  hashless eviction. `test_gh1748_wave_script_handoff.py` and
  `test_gh1829_nigeria_w1_pp_housing_proven_empty.py`.
- Nigeria `_/CONTENTS.org:3535–3644`: one physical W3 date script with two
  logical own-cover visits. The stored W3 numeric month is authoritative,
  not decorated value labels or PH alternate text. Logical PP is not a
  civil-year condition. Hosted W5 is outside the four dated folders.

## §3 Definitions

Use `STANDING.md` §3–4 and `CLAUDE.md` Cache Behavior, the GH1071
managed-read ledger and the GH1748 Country snapshot ledger. Datum and
reports must describe the same admitted pre-finalize result. Valid
empty/absent report metadata retains its existing meaning. This is not
new parse, coverage, generation, or production authority.

## §4 Invariants

No changes to source data, registry policy, YAML/legacy Make/Country
readers, publication, byte ownership or any writer. No restamp for a
hashless script Wave. Keep original open-error behavior. Initial old
managed payload errors are the only recoverable errors, still rejecting
only the observed same identity. New or retained script output remains
strict. Keep existing library engine, index policy, typed frame and
attrs, plus existing grain/date scope and warning order. Do not put
transport markers in returned frames or alter the existing Wave gate
tuple. No network, data sources or shared cache validation.

## §5 Reuse and scope decision

Reuse the index-policy decoder and already-open footer parser, plus
existing report replay. Add only a script-Wave stream adapter for the
two existing error policies; a body reconstructed from its filepath
would repeat the defect. The recoverable gate replays its admitted
observation, while the existing fresh/retained branch replays after
strict decode. No change to generic managed-getter signatures or
Country footer routing. The change to fingerprinted `Wave.grab_data`
may move wider cache keys; measure representative keys and disclose
the scope, without new exclusion or claim about existing objects.

## §6 Open scope

The sealed generated same-file eviction RED is independent of the old
ten-visit report-free Country artifact and of the strict Date Make
planner. This patch neither attributes nor edits them. Confirm
candidate unlink/replacement, genuinely unstamped, error catch,
ownership and existing handoff tests before recommending it.
