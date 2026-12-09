# Prior-Art Ledger — #1045 Burkina Faso roster age overflow

**Search tier used:** git and ripgrep on narrow 56a2e1a5. Inherits
[STANDING.md](STANDING.md), CLAUDE.md and lsms_library/data_info.yml.
See the prior [Burkina roster clock ledger](1045-burkina-roster-cover-clock.md).

## §1 Task, restated

The 2018–19 and 2021–22 EHCVM household_roster row hooks can abort on a
nonfinite reported age before handing off to `age_handler`. At the exact
narrow parent, the stock Stata decoder preserved invented `Inf` / `-Inf`
labels on the exact S01 role and both ordinary Waves raised `OverflowError`.
Route only this overflow through the existing missing-reported-age path.

## §2 Existing machinery

| Symbol | Source | Existing semantics and test |
|---|---|---|
| `Age(value)` | `lsms_library/countries/Burkina_Faso/{2018-19,2021-22}/_/mapping.py` | Four roster components, including French DOB month lookup. Also accepts the scalar assets Age without DOB handling (#321). Untouched. |
| `household_roster` pre-cast | same mapping files | `int(float(age_raw)) < 0` masks negative direct-age sentinels before passing the original nonnegative input. Shared `age_handler` does not catch this overflow either on the exact narrow prerequisite. Extend the local existing branch only. |
| `age_handler` | `lsms_library/local_tools.py` | Uses the existing cover/DOB/age agreement, otherwise reported-age or existing nominal fallback. `test_gh1045_burkina_roster_clock.py` already covers selected Wave grammar and ownership. |
| `departed_members` | `2021-22/_/mapping.py` | Only own Panel leavers carry a reason, and missing MonthsSpent is retained. `test_gh1565_burkina_leavers.py` and the country note apply. |

## §3 Definitions & conventions in force

The same released S00 visit-1 `s00q23a` spec remains in each EHCVM YAML.
2018–19 has one own cover. 2021–22 joins two own cover/source pairs on their
distinct existing namespaced keys. See COUNTRY `_/CONTENTS.org`'s 2026-12-08
clock and 2026-12-02 leaver notes. EMC 2014 directly reports `B4` and is outside
these roster hooks.

## §4 Invariants & assumptions

Do not change finite truncation, thresholds, clock ownership, timestamp
grammar, DOB components, nonnumeric error paths, declared files, keys,
namespaces, leavers, assets, or 2014. No claim about native malformed values.
No shared parser or age-handler change. Phase 4 calendar choices remain open.

## §5 Reuse decision

Extend only the two existing pre-casts with `except OverflowError`, selecting
their already-established missing direct-age carrier `None`. No new helper,
estimator, or date authority.

## §6 Open questions for the human

None for this narrow guard. This does not resolve Phase 4.

### Phase 3 — verification

- Roster hooks — OK (§2–§5): existing negative-sentinel conversion and shared
  age estimator preserved, with only conversion overflow selecting `None`.
- Regression oracle — OK (§1, §4): stock Stata decoding and real Wave with
  invented coordinate/clock/finite/sentinel and leaver controls.
