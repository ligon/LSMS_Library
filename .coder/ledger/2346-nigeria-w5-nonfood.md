# GH #2346: Nigeria W5 nonfood expenditures (2023Q3, 2024Q1)

**Search tier used:** ripgrep + git. No GitNexus index here.

Base: 968d5dfac (PR #2385, GH #2326), itself on development ead9c1d5a.

## §2, §5 Existing machinery and reuse

- Same table, columns and rule as W1-W4: one row per amount above 0, never
  annualised, `RecallWindow` from the questionnaire. W5 has one new wave script, one
  Make rule, two maps in `nonfood_items.json` and one folder in the compiler.
- `Country._nigeria_w5_nonfood_answer` (GH #1288) answered a W5-only request with an
  empty table and pinned six digests to prove it. The claim is now false, so the
  method and its test file are removed.
- The new Make rule moves the digest of Nigeria's Makefile. Three other pins on it
  are renewed (housing and plot_features in `data_scheme.yml`, the W5 date owner in
  `country.py`): their own recipes did not change.

## §3-§4 Decisions

- A label is shared with W1-W4 only where both forms print the same item: 62 of
  116. Health care, the clothing-material residual, rain gear, sports equipment and the
  clothes and shoes by sex have changed content and get other names. Evidence and
  tables: Nigeria's `CONTENTS.org`, "Wave 5 asks another list".
- Zero and unanswered items: W5 has none, so serving them as Ethiopia does (the open
  question from #2326) would add no row here.

@@MEASURED@@
