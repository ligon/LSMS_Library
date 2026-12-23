# Prior-Art Ledger — sweep/comparable-sets-20261223 (GH #2123, #2112, #2146)

> Per-task ledger. Inherits `STANDING.md`; cites `CLAUDE.md` and
> `a5-sale-screen-20261220.md` rather than copying them.

**Search tier used:** ripgrep+git floor (the GitNexus server is not available here).

**Base:** `23ac02291`.

## §1 Task, restated

Extend the read-time comparable-set screen of PR #2207; do not build a second one.
- GH #2123, ruling U11 (`uganda-rulings-20261219.md`): "the purchase-above-use
  check goes into the shared sale/use diagnostic (A5)".
- GH #2112, ruling A5: "compare only the pairs a country declares comparable",
  count the rest per wave as uncheckable, "Report-only; never alters a value;
  read time, 0 hashes".  Value (#2112) and purchase above use (#2123) are named
  there as later instances of the same mechanism.
- GH #2146, ruling U12: declare Uganda 2015-16.

## §2 Existing machinery

| symbol | path | reuse / extend / new |
|--------|------|----------------------|
| `Kind`, `KINDS`, `_parse_registry`, `_partition`, `audit_comparable_sets`, `format_report` | `comparable_sets.py` | extend |
| `check_quantities`, `_emit_quantity_report`, `_format_quantity_report` | `quantity_audit.py` | extend: two sites, two warning classes |
| `_EXCLUDED_CALLABLES` | `_build_registry.py` | extend: `screen_comparable_sets`, `_check_shape` |

Blast radius: `check_quantities` has one production caller
(`Country._finalize_result`).  Malawi and Ethiopia run the same `_partition`.

## §3 Definitions & conventions in force

- Uganda `plot_inputs` serves one `u` and no purchase unit: ruling U5(i),
  `Uganda/_/CONTENTS.org`, "the 2019-20 purchase quantity and litres".
- Nigeria Q12 and Q18 do not share a reference period: `Nigeria/_/CONTENTS.org`,
  2026-12-18 entry.
- Uganda condition code 99 has a label in 2018-20 only: `CONTENTS.org`, "Code 99
  is merged across vintages".

## §4 Invariants

- Report only; the frame is returned as it came.
- No silent agreement.  A column the table lacks must be named by the set
  (`part_unit: same-as-whole`, `units: not-applicable`), or the loader refuses.
- One kind that cannot run does not silence another.

## §5 Decisions no ruling settles

| point | chosen | alternative |
|-------|--------|-------------|
| unit of a Uganda purchase | a claim per set, with evidence from the form | serve `Unit_purchased` (ruling U5(i) says no column) |
| fertilizer | judged in kg only | leave out (the issue counts pesticide only), or also judge litres |
| input type "other", blank or unreported | not judged (412 pesticide, 6 fertilizer purchase rows) | judge them: the unit rule is the same |
| `Purchased` not yes, or no payment | not judged | judge on the quantities alone |
| a harvest value on no positive harvest | not judged, as in the issue; 21 lines, none above | judge them |
| condition 99 in Uganda 2015-16 | excluded; no sale pair has one | keep, as in 2019-20 |

## §6 Open questions for the human

None that blocks.  Left out: the sold kg factor (Q7d) of Uganda 2011-12 and
2013-14, which only 2015-16 serves (ruling U12); its counts are in `CONTENTS.org`.

---
### Phase 3 — verification

VERIFY
