# Reported kg per unit against the label's stated mass, and Uganda's last two waves (GH #2216, #2129)

2026-12-24, base `6f641566f`. Per-wave tables: `Uganda/_/CONTENTS.org` and
`Burkina_Faso/_/CONTENTS.org`, entries of this date.

## What was reused

- `harvest_kg_factors`' ladder and its one screen, `_reported_factor_rules` (reported,
  shipped and sold factors). A fourth reason, `off_label`; no second screen.
- `SURVEY_KG_LABEL_BAND` (0.1, 10.0) and `_kg_unit_mass(volume_as_mass=False)`, both
  already used by the `kg_used_off_label` report (#2128). `_stated_label_mass` is that
  code moved into a helper, so the report and the rule cannot differ.

## Three commits, separable

1. the rule as ruled: mass labels only, sold factors included, order after a refusal unchanged;
2. the exception: a report of exactly 1 below the band is kept (option B);
3. 2009-10's Q6d and 2005-06's Q3d wired as `KgFactor`; `KgFactor_raw` removed.

Ruled @ligon 2026-12-24, "Option B": the rule, with reports of exactly 1 left as they are
and listed. Not taken: **A**, commit 1 alone (Uganda 53.93M kg, Burkina Faso 2014 19.91M).

## Figures, all three commits, cold

| | no rule | A, not taken | B, served |
|---|---|---|---|
| Uganda `harvest_kg` rows | 103,386 | 103,386 | 103,386 |
| Uganda `harvest_kg` kg | 52,797,517.92 | 53,925,008.12 | 52,888,867.02 |
| Uganda reported / survey_median / metric / none | 136,632 / 6,157 / 8,430 / 5,132 | 136,402 / 6,354 / 8,463 / 5,132 | 136,511 / 6,245 / 8,463 / 5,132 |
| Uganda refused (of which `off_label`) | 663 (0) | 893 (230) | 784 (121) |
| Uganda served off-label | 230 | 0 | 109, all a report of 1 |
| Uganda `unknown_plot` kg left out | 118,788.90 | 121,758.90 | 118,788.90 |
| Burkina 2014 `harvest_kg` kg | 19,438,446 | 19,911,829 | 19,469,794 |
| Burkina 2014 refused (`off_label`) | 1,130 (0) | 1,167 (37) | 1,163 (33) |

Before all three, Uganda was 97,925 rows and 45,924,317.45 kg.
Of A's 1.13M kg in Uganda, 1.04M comes from the 109 rows that report 1.

## Limits

- A label that states no mass gives no second opinion: cabbage 85,000 kg, tobacco 40,000,
  matoke 40,300 and pawpaw 14,400 are served, and no screen names them.
- An exact-1 report enters the wave's `survey_median` pool, as before.
- Rebuilt once: every table of Uganda and Ethiopia (63 of 585 country hashes, 417 of 2,478
  wave hashes, 0 of 53 build fingerprints; probe at `25fe42a6c` against `6f641566f`), and
  no other country. Uganda's other 32 tables are frame-equal.
