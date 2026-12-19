# Prior-art ledger — #1288 Malawi IHPS 2013 food-coping source binding

Search tier: exact Git, ripgrep, existing generated Wave receipts.

## §1 Task

Check whether the one ordinary declared 2013–14 Malawi `food_coping` Wave can run stale Python bytes under new input keys. If reproduced, bind the existing helper to the configured source, with no science, writer, Make or materialization policy changes.

## §2 Existing machinery

- Reuse the lexical `malawi.py` binding and `local_tools._exec_declared_source_module` already used by `Malawi/2013-14/_/plot_features.py:10–21`. See `1288-malawi-2013-plot-named-source.md` and `tests/test_gh1288_malawi_plot_features_declared_source.py` for the existing ordinary Make, generated private L1, Wave keys and installed-path checks.
- `Wave._input_hash` already includes the Wave script, its literal `HH_MOD_H_13.dta` source role and the configured country helper. `Country._own_table_cache_hash` also fingerprints the helper. No new dependency collector, key policy, or Country helper.
- Country registration is `Malawi/_/data_scheme.yml:216–228`. The actual Wave script is `2013-14/_/food_coping.py`; the separate Make leaf is `Malawi/_/Makefile:54–66` (`tests/test_gh1237_malawi_make_prereqs.py`). The country compiler only concatenates its leaf frames.

## §3 Definitions and conventions

`Malawi/_/CONTENTS.org:747–789,3926–3944,5148–5158` and `_/malawi.py:3775–3846` establish one IHPS Module H household identity (`y2_hhid`), five H02 strategies, reported days in the past seven (`Days`), and rejection of values outside 0–7. It is not the IHS2 three-day intake Module H or a later split XS/Panel wave. Nothing in the TODO/WAITING notes contradicts the source ownership. See standing §§3–4, CLAUDE.md and the canonical data schema.

## §4 Invariants

Preserve the single recorded Module H role, its relative path, bare-script package behavior, original household and strategy index, numeric reading and optional/unanswered observations, `Days` reduction, Make rule and managed-path writer. No native data, source acquisition, provider, shared cache, compiler, ownership/manifest or hashless admission change.

## §5 Reuse decision

Reuse tested local source execution and existing fixture discipline, with a generated warm-cache check explicitly separate from fresh producer assertions. Use the structural source-binding assertion for baseline RED and a normal paired generated Wave oracle; do not construct old bytecode or manipulate source timestamps. The fixture generation marker distinguishes valid source bytes, not scientific policy.

## §6 Open questions

None if the one actual producer is reached and keys and payload are both proved. Do not extrapolate to other Module H Waves or direct-Country orchestration under #1831.

## Phase 3 verification

- OK (§§2, 4): Exact baseline source-binding structure fails and the normal generated Wave passes. On the runtime child, both pass on the same fixture. This is not a stale-bytecode runtime reproduction.
- OK (§§3, 4): Typed eight-row generated A preserves y2_hhid, zero, missing and out-of-range behavior. The independent normal configured helper B differs only at the deliberate fixture control. The fresh warm direct Wave yields identical B after the generated Module H blob is withheld, leaving the private Wave output bytes and inode unchanged. No Country output is written.
- OK (§§2, 5): tests/test_gh1237_malawi_make_prereqs.py checks the unchanged stock Make rules. The combined focused suite passed 92. Scope census moves 26 Malawi Country keys and 22 declared IHPS 2013 Wave keys (26 in the all-country-table IHPS Wave grid), none of 32 shared framework keys or measured Niger controls. These are metadata comparisons, not measured rebuilds.
