# Prior-Art Ledger -- farm_participation, Tanzania (GH #2211, 2026-12-23)

> Per-task ledger.  Inherits `STANDING.md`, `CLAUDE.md` and
> `sweep-agw-participation-20261221.md` (stage 1).  Rulings and mapping:
> `SkunkWorks/farm_participation.org`.  Served semantics, counts and the
> evidence for each omission: Tanzania `CONTENTS.org`, "farm_participation:
> the filter questions" (not repeated here).

**Search tier used:** ripgrep; GitNexus was not used.
**Branch:** `sweep/tanzania-participation-20261224`, base `b6fdf86d2`.

## Reused

| need | machinery |
|---|---|
| spine, responses, disagreements, attrs | `lsms_library/farm_participation.py` `build`, `check_spine`, `read_screen` |
| round-3 key correction | `tanzania_nps_plots.derive_corrected_y3_hhid` |
| build path | the Makefile's generic last rule; the Makefile is unchanged (its digest is pinned) |

## New

- `Tanzania/_/tanzania_participation.py`: the filter-page mapping, round 1's
  form codes, `pad`, the derivation's inputs.
- `farm_participation.report_not_served`: a wave the spine file lists under
  `_not_served` gets a `not_served` record in attrs, and a caller who names it
  a `WaveNotServedWarning`.  Read path, in `_EXCLUDED_CALLABLES`.

## Traps met

- `build` reads a household absent from a question's file but present in
  another file of the wave as `not-asked` (Malawi's two forms).  For Refresh
  households and U-2 that would be false: `pad` gives them blank rows.
- `ag3b_38` / `ag3b_40` sit in the short-rains section 3B and ask about the
  LONG rains.  They are no evidence on `ag2a_12`; section 4B's crops are.
- No `Independent Wave Leaves` entry, as for the other three countries.
- The 2019-20 reason sits in `farm_participation_spine.json`, a build input:
  rewording it re-warms Tanzania.
