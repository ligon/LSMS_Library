# Prior-Art Ledger — GH #1045 ordinary crop-month owner evidence

Search via git and ripgrep on exact private 42221d67, inheriting STANDING.md,
1045-mali-eaci-crop-month-make.md, CLAUDE.md and lsms_library/data_info.yml.

## §1 Task
Keep Mali and Niger ordinary Country month receipts attributable to the
physical Wave that supplied the returned parquet, before the general
replay normalizer can overwrite the binding. No survey values change.

## §2 Existing machinery
`Wave._fresh_script_parquet` and `Wave.grab_data` already pass their open
`_CountryCacheFooter` to `_replay_wave_stamp`. `_require_crop_month_reports`
knows the exact applicable columns and the shape of a valid original
report; `_strict_date_consumer` distinguishes requested waves from the
wider build union. The existing owner-specific collectors in
`Country._own_table_cache_hash` version only Country evidence.

## §3 Authority
Mali CONTENTS and the prior Mali and Niger ledgers identify the exact
local month operands and EHCVM structural nulls. Their interpretation,
including option-specific aliases and zero evidence, is not edited.

## §4 Invariants
Only the same-open original Wave footer may supply scoped Mali or Niger
crop month evidence. Foreign, incomplete, duplicated, or already replayed
pairs cannot certify a later request. Preserve a complete original but
unparsed unselected sibling without warning for the other wave, preserving
its later strict refusal. Keep normal generated payloads and coverage
unchanged. Keep other countries and both prepared Make producers intact.

## §5 Reuse
Reuse existing physical footer, validator and strict scope gates. Filter
before general replay, in either mode, because nonstrict publication is
also served by later strict requests. Fold the exact filter into only the
Mali and Niger crop_production Country keys. A Waves-only key transition
would not express the changed normalized Country evidence contract.

## §6 Verification boundaries
Compare both modes and selected/unselected warm paths with generated
fixtures, including the independently reproduced public false success.
`assume_cache_fresh` deliberately bypasses generation verification; this
change does not reinterpret that explicit override or certify an old
private artifact. Verify key scope separately from actual rewarming.
