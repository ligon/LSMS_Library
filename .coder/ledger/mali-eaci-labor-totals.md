# Mali EAC-I person-day totals

**Search tier used** — ripgrep and git history.

## §1 Task, restated

Keep a computed passage total in `plot_labor.PersonDays` when it coincides
with a missing code for a survey answer. The two Mali EAC-I wave builders
have already decoded every worker and day answer before multiplying them.

## §2 Existing machinery

| Symbol | Location | Role and checks |
|---|---|---|
| `_num`, `_prod` | Both EAC-I `_/plot_labor.py` scripts | Mask individual answers, then multiply. Exercise both scripts with synthetic inputs. |
| `plot_labor_finalize` | `Mali/_/mali.py` | Filters empty lines and groups by source across passages. Preserve its ordinary split handling for callers passing raw fields. |
| `plot_labor_inputs`, `_eaci_summed` | `Mali/_/mali.py` | Return raw and masked cells in parallel. Check these against the underlying columns for both passages. |
| `workers_times_days`, `union_line_keys` | `labor_days.py` | Reproduce reported days and carry the derivations of contributing lines. See `test_plot_labor_keys_ehcvm.py`. |
| `total_labor_days` | `transformations.py` | Check household totals against an independent grouped sum. |

## §3 Definitions in force

See `STANDING.md` §3, `data_info.yml` for `plot_labor`,
`derivations.yml` for `::plot_labor::workers-times-days`, and
`Mali/_/CONTENTS.org` under the 2026-12-21 registry entry for G9 Q1
and the EAC-I questionnaires. The pre-existing second mask is also
documented in `sweep-plot-labor-keys-20261221.md` under “Observation”.

## §4 Invariants

Retain the original worker × day rule, all input masks and gate evidence,
the positive-content filter, the wage treatment, missing-only sums and the
two EHCVM builds. Issue #2007 governs the 2017–18 gate contradiction.
See `STANDING.md` §4 for the cache and served-result invariants.

## §5 Reuse decision

Extend the common EAC-I finalizer to distinguish computed days from raw
fields. Reuse both original wave scripts, every registered derivation and
the complete row-by-row replay. No other survey answers change.

## §6 Decisions

No additional assumptions. Questions about missing gate answers, units
and day-count labels are separate.

## §7 Verification

The independent replay compared cfea9c0ae and a11079e5b. Across the
four passage files, all 67,117 input rows agreed with the original
worker, day and cash responses and the corresponding masked columns.
The two scripts and `plot_labor_finalize` meet §§2–5. The retained
total is the sum of the products of already masked worker and day
cells. Every qualifying sum is 99. The 13 earlier and 148 later sums
involve no coded factor or overruled gate. No wage sum equals a code.

| EAC-I round | Added days | Household totals that rise | Rows returned to the table |
|---|---:|---:|---:|
| 2014–15 | 1,287 | 9 | 0 |
| 2017–18 | 14,652 | 107 | 3 |

Every keyed day, wage and derivation agreed with the rebuilt lines,
including all 1,514 overruled gates. The two EHCVM frames matched.
The registry wording and `plot_labor_inputs` documentation now describe
the operation applied at each stage (§3). No registry function changed.

Both synthetic script tests failed on the old finalizer and passed
after the change. The focused selection passed 384 checks. Removing
the fix, disabling either answer mask, accepting only sums of 99 or
changing the aggregation each failed the intended test. Eight such
faults were caught and both controls passed.

A private integration trial with #2492, #2493 and #2503 passed 214
checks. Across 15 countries and 44 rounds, the three added rows raise
the labour count to 950,655. All household totals match independent
sums. The same four rounds warn. The 572,843 input rows across the
seven #2503 countries and their nitrogen estimates match that branch
alone. Of 3,256 fingerprints, 29 country tables and 116 waves changed,
all in Mali.
