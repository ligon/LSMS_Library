# Regional check, written before it was run (2026-12-24)

**Question.** Is a region's food price level relative to its country, built from household purchases only, the one real market prices show?

- **Ours:** `rel_national` in `levels_region.parquet` as it stands (sha256 below), in logs. Nothing in it is changed for this check.
- **Market:** a country-wave's regional index from market prices alone. Log price of each non-thin region cell on region and food effects, food weights
  = the mean over countries of each food's share of purchase spending; weighted mean of the regions set to 0 with `spend_share`.
  Market cells: every non-thin cell, hidden or visible. A region needs 5 foods that another region also prices; a country-wave needs 4 regions.
- **Scores**, over regions, every country-wave alike:
  1. median |ours - market| against the same for "no regional difference" (ours = 0). **Pass: ours smaller, 95% interval of the difference (country-waves resampled) excluding 0.**
  2. The slope and correlation of market on ours, pooled within country-waves. Reported.
  3. The same for `rel_raw` (plain regional medians). Reported beside it, whichever is better.
- With and without Ethiopia, and by country. The market index has its own error, so a correlation of 1 is not reachable.
- The market prices used have already been opened by the scorer. The regional index was built by an agent that never saw them.
7642785a52b2c3376d8238dd2d1a2b02893183362714937c97c456912bdf80f8  /tmp/claude-0/s/234018775738/scratchpad/pm/levels_region.parquet
