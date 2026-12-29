# Tanzania original plot dates (GH #2107, #2119, #2120)

Search tier was ripgrep and Git history at `60ea6d443`. Paths under
`T` refer to `lsms_library/countries/Tanzania`. Inherits [STANDING](STANDING.md).

## §1 Task

Reconcile the three original-release questions with later decisions for
`plot_features`, `crop_production` and consumers of the short-rains year.
Add country notes and exercise existing behaviour with synthetic answers.

## §2 Existing machinery

| Symbol or record | Source | Use and existing checks |
|---|---|---|
| Original members and questions | `T/2008-15/Documentation/SOURCE.org:19–48`, `T/2014-15-EXT/Documentation/SOURCE.org`, `examples/tanzania_nps/{members.tsv,fields.md,coverage.tsv}` | Release, form and complete keys. See [#2097](2097-tanzania-nps-agriculture.md) §§2–4 and `tests/test_gh2097_tanzania_nps_agriculture.py`. |
| `WaveSources.read` | `lsms_library/source_access.py:369–400` | Native codes, optional verified replay. See `tests/test_source_access.py` and [#2158](2158-tanzania-tier-a.md). |
| `YEAR_QUESTIONS`, `season_years`, `add_season_year`, `inputs_season_year_conflict` | `T/_/tanzania_nps_plots.py:215–236,566–667` | Compare answers per release and interview. [#2284](sweep-tanzania-rains-20261223.md) §7 and `tests/test_gh2284_tanzania_season_year.py`. |
| Other callers of the same year rule | `T/_/tanzania_nps_inputs.py:414`, `tanzania_nps_labor.py:230`, `tanzania_plantings.py:164–165` | See `T/_/derivations.yml:962,1033,1147` and the early inputs, NPS labor and #2575 tests. |
| `plot_attributes`, `round_plot_features` | `T/_/tanzania_nps_plots.py:299–357,500–561` | Use status, roster and cultivation. [Plot decisions](sweep-tanzania-nps-plots-20261221.md) and `tests/test_gh2097_tanzania_nps_plot_features.py`. |
| `_round_columns`, `harvest_rows`, `_round_columns_needed` | `T/_/tanzania_nps_crops.py:111–132,293–335,538–543` | Perennial end month and mask. [Crop decisions](sweep-tanzania-nps-crop-20261222.md) S2-Q4 and `tests/test_gh2097_tanzania_nps_crop_production.py`. |
| `_months_to_int`, `decode` | `T/_/tanzania.py:1151`, `lsms_library/missing_codes.py:900`, `T/_/missing_codes_tier_a.yml:187–190,201–204,276–279` | Month-only parser and field-specific decisions. See `tests/test_gh1045_tanzania_harvest_month.py` and `tests/test_missing_codes.py`. |

## §3 Definitions in force

Use [STANDING §3](STANDING.md), `lsms_library/data_info.yml:1070–1079,2909–2922,3420–3441`,
`CLAUDE.md` (Missing-value codes and Dates), and `T/_/CONTENTS.org`
(#114, #449, #2097, #2284, #2427). The original question numbers are in
`examples/tanzania_nps/fields.md`, sections on survey rounds and plot characteristics.

## §4 Invariants

Inherit [STANDING §4](STANDING.md). Follow the Tanzania panel and multi-round
skills. Keep native interview and plot keys within each release, before the
UPD key corrections and panel walk. Count every reported answer for consensus,
including on plots outside the served short-rains set. Keep 2862 and 3455
separate. Preserve blanks, zeros, skip codes and inconsistent answers.

## §5 Reuse decision

Exercise the existing selectors, conflict reader, month parser and use-status
mapping. The new cases distinguish two 3B listing questions, independent Q7
components and Q22–24 from current use. No new parser, decoder, derived
quantity, public field or diagnostic.

## §6 Open questions

A conflict cannot select a true season. An impossible year cannot explain
why the date is unavailable. Intentional carry-forward of a fallow answer
would require documentation of that specific edit.

### Phase 3 — verification

- Country notes — OK (§§2–4). All eleven table rows match the release
  comparisons. Five of the six usable months alongside an impossible year
  are end months. Each survived the crop builder.
- Plot selection and conflict-input tests — OK (§§2, 4). An answer on a
  plot outside the short-rains selection can affect another plot. Repeated
  answers retain their source member.
- Perennial and quantity tests — OK (§§2, 5). Strict parsing sees only the
  end month. Round 2 harvest and sale quantities retain the same literal
  that cannot name a year in later rounds.
- Fallow tests — OK (§§2–5). Both sections keep the reported answers.
  Only the use question determines the nullable flag. In the earlier
  rounds the question after the valuation still supplies tenure.
