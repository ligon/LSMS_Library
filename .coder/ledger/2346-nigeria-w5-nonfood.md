# GH #2346: Nigeria W5 nonfood expenditures (2023Q3, 2024Q1)

**Search tier used:** ripgrep + git. No GitNexus index here.

Base: 968d5dfac (PR #2385, GH #2326), itself on development ead9c1d5a.

## §2, §5 Existing machinery and reuse

- Same table, columns and rule as W1-W4: one row per amount (and, since
  2026-12-23, per unanswered item: §3-§4), never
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
- The 54 new labels were compared with every label of Ethiopia, GhanaLSS, Togo and
  Uganda. Three were spelled as in GhanaLSS. Raincoat and musical instruments are the same
  thing there. "Other insurance" is not, because GhanaLSS lists vehicle and building
  cover separately, so W5's says what it leaves out.
- Unanswered items are rows in the older rounds, as in Ethiopia (maintainer's ruling,
  2026-12-23). `Answer` has Ethiopia's four words. W5 has no such item. A 0 recorded beside a
  Yes is served as 0 and an amount beside a No is served, both as Ethiopia does.
- The rule is in one module, `Nigeria/_/nigeria_nonfood.py`. The four older wave scripts were
  copies of one another; they now hold only their files and windows. The rule is not shared
  with Ethiopia's module: that one is a `df_edit` hook over text items, and moving it would
  rebuild Ethiopia. `tests/test_gh2346_nigeria_nonfood_answers.py` holds the two together.

## §6 Measured

Private data roots, cold, 968d5dfac against fe2790d87:

- 2023Q3 66,482 rows and 2024Q1 67,822: every positive amount of the six files, once,
  summing to 417,956,695 and 502,996,856 naira.
- The eight earlier rounds: 464,930 rows. Later commits change one label and text.
- Rows added in the eight older rounds: 11,462 (304 Yes with a blank amount, 78 Yes with 0,
  11,079 with a blank Yes/No, 1 undocumented). Total 610,696 rows. No amount above 0 moves.

## Follow-up, 2026-12-24
- Item 316 in 2010Q3 was `Vitamins`, elsewhere `Vitamin` (222 in W5).  The eight W1-W4 forms all
  print "Vitamin suplements" (PDF pages 39, 64; 62, 69; 40, 55; 36, 54), so it is one label now.
  729 rows of 2010Q3 change name and nothing else; Nigeria's 26 tables rebuild.
- The W5 names are compared with the released value labels of their codes: each must be closest to
  its own.  Three names need the released wording spelled out (`REWORDED` in the test).
