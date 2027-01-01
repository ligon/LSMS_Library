# Prior-Art Ledger — GH #2847, what a sale of unknown size is (second rulings)

**Search tier used:** ripgrep + git floor (GitNexus did not connect).

## §1 Task, restated
`transformations.gross_crop_revenue` is a read-time transform on a served
`crop_production` frame (Mali and Malawi serve the marker `Sale_response`,
`lsms_library/crop_sale_response.py`). The first rulings (D1 to D3) left five
questions as module switches. The maintainer ruled on them on 2026-12-31:
keep a positive sum beside a sale of unknown size as a lower bound and mark it
per household; a coded amount, a sold quantity with a blank receipt and a
harvested crop with no sale record are sales of unknown size; a "No" on an
unfinished harvest and the harvest test on an unanswered gate stay as they are.

## §2 Existing machinery
| symbol | path | what it does | reuse / extend / new |
|---|---|---|---|
| `unknown_sale` | `lsms_library/crop_sale_response.py` | row mask read by the transform | extended: `unknown_sale_rules` names the rule; the mask is derived from it |
| `gross_crop_revenue` | `lsms_library/transformations.py` | sum of `Value_sold` per household | extended: `Derivation` column, `rules` in attrs |
| framework registry | `lsms_library/derivations.yml`, `derivations.py` | `countries:`-scoped entries for read-time tables (`::crop_expenditures::*`, `crop_expenditures.sale_inputs`) | reused: one entry, `inputs` reads the served table |
| `audit_gross_crop_revenue` | `lsms_library/_partial_sum_disclosure_audit.py` | G11 record; calls the transform and reads `Gross_crop_revenue` | untouched (tests pass with the added column) |

Call sites of the edited symbols (`rg`): `unknown_sale` and the removed
switches are named only in `crop_sale_response.py`, `transformations.py` and
`tests/test_gh2847_crop_sale_response.py`. `gross_crop_revenue` is called by
the audit module above and by 12 test files.

## §3 Definitions in force
- `Sale_response` vocabulary: `data_info.yml`, `Columns: crop_production`.
- Derived values: CLAUDE.md "Derived Values"; a key names an operation; a
  framework entry lives in `lsms_library/derivations.yml`.
- NA `Sale_response` also means "the crop's sale is on another row"
  (`serve`'s docstring; Malawi "Nothing is allocated").

## §4 Invariants
- `classify`, `answers` and `serve` are in Mali's and Malawi's build
  fingerprints (imported by name). Nothing they reference was edited, so no
  cache moves: measured 0 of 641 tables, 0 of 2,770 wave-tables, 0 of 38
  framework fingerprints, 0 of 59 build-transform fingerprints against
  `e7fe15f03`. A test probes four edits to the revenue rules.
- A pooled frame holds countries that do not serve the marker, and `Feature`
  gives them the column: EVERY rule applies only in a country and wave where
  some row carries one (review G1; the first version gated the no-record rule
  alone, and the sold-quantity rule reached Ethiopia, Uganda, Nigeria, Burkina
  Faso and GhanaSPS when pooled with Mali).
- No positive sum is omitted: total revenue and positive households are the
  plain sum's.

## §5 Reuse decision
- **Carrier of the lower bound: new column `Derivation` on the transform's
  result**, with a registered framework key. The result had no `Derivation`
  column; it is added only where the frame carries `Sale_response` (the
  condition of the attrs), so every other country's result keeps one column.
  Alternatives not taken: a boolean column (a second vocabulary for what the
  registry already names) and attrs alone (the ruling asks for a mark per
  household). `gross_crop_revenue` is not a table of `data_info.yml`, so there
  is no column declaration to add.
- **The switches are gone.** All five are ruled, so they are the rule:
  `UNKNOWN_RULES` names each case, and a household is reported under every
  rule its rows take. `Sale_unserved` (Malawi's dry season) is still undecided
  and stays a column read when present.
- **"No sale record" is judged on the row, with one exception per household
  and crop**: a recorded amount elsewhere on the crop. Row grain alone marks
  6,032 of Malawi 2024-25's 6,427 positive households; crop grain alone (any
  marker on the crop) misses 15, 3, 24, 5, 0 of the households the ruling
  names, because one label covers several crop codes.

## §6 Measured (cold, served frames)
Mali and Malawi `CONTENTS.org`, last GH #2847 entries; pinned in
`tests/test_gh2847_revenue_unknown_sale.py`.

## §7 Review of 2027-01-01
- G1 fixed as above; pinned on the served frames by pooling Mali with each of
  the five countries.
- G3: the households left out are a registered deletion
  (`::gross_crop_revenue::zero-beside-unknown-sale-omitted`, `rows: 0`,
  `omitted_inputs`).
- G4: `missing_codes.decoded()` is the public context for a served read inside
  `native()`; no build callable refers to it (0 hashes moved).
- G2 is with the maintainer. Prepared: `LOWER_BOUND_RULES` names the rules
  that mark a positive sum. Option (b) is that tuple without
  `UNKNOWN_NO_RECORD`: one line, plus the pins of Malawi's lower bounds
  (2, 0, 0, 15, 1 marked in place of 166, 54, 217, 188, 152). Option (c)
  cannot be judged on the served frame: it needs Malawi's build to serve or
  count the I/Q lines that match no harvest row (a Malawi cache event).
