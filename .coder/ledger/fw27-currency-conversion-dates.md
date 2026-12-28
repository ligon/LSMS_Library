# Prior-art ledger — fw27 currency conversion row dates & fieldwork-midpoint fallbacks (GH #2334, GH #2197)

## §1 Task

Address two read-time currency-conversion date issues without moving any build/cache hash:

1. **GH #2334 (`market_prices` and non-household row collection dates):** Allow tables without a household `i` level to declare per-table row collection-date columns in `lsms_library/data_info.yml` (`Conversion Dates: market_prices: {year: Year, month: Month}`), so `Country(...).market_prices(numeraire=...)` and `Feature('market_prices')(..., numeraire=...)` convert each observation as of its own collection `(Year, Month)` rather than the wave's first year, while never reading `Year` on unmarked tables such as `shocks`. Record per-source row counts in `attrs['conversion']['date_sources']` and carry `attrs['conversion']` across `Feature()` assembly.
2. **GH #2197 (fieldwork-midpoint fallback for undated rows):** When `interview_dates is None` (automatic date resolution) and a row has neither a served household `interview_date` nor a declared `row_date`, prefer a fieldwork-midpoint Timestamp — first from the in-window served `interview_date` timestamps of `(country, wave)` when present (excluding multi-year outliers outside `[first_year - 1, last_year + 1]`, such as Ethiopia W5's 18 rows dated 2014), and second from an evidenced documented fieldwork window in `lsms_library/conversion/fieldwork_windows.yml` — falling back to `wave_nominal` (`Timestamp(first_year, 1, 1)`) only when neither is available or when `interview_dates={}` explicitly requests nominal fallback.

## §2 Existing machinery

- `lsms_library/conversion.py`: `convert()`, `_query_dates()`, `_interview_dates()`, `_load_factors()`, `conversion_targets()`.
- `lsms_library/currency.py`: `_load_data_info()` (cached `lsms_library/data_info.yml` reader), `CURRENCY_LEVEL`, `_all_monetary_columns()`.
- `lsms_library/country.py` (`12471-12473` and `12720-12722`): the two `numeraire=` call sites invoking `conversion.convert(value, to=numeraire, country=self.name)`. Using an out-of-band `ContextVar` (`_conversion_table(name)`) in addition to an optional `table: str | None = None` keyword argument on `convert()` preserves test stubs that monkeypatch `conversion.convert` with `(frame, *, to, country)` (`tests/test_gh1710_asset_aggregate_labels.py:396`, `tests/test_recall_period.py:733`).
- `lsms_library/feature.py`: `_ATTRS_CARRIERS` registry (`GH #873`) and `tests/test_feature_attrs_carriers.py` / `tests/test_gh1136_roster_derived_attrs.py`. Peer PR `#2531` (`GH #2221`, Ethiopia 2014 out-of-window timestamps) also registers `"conversion"` at `_ATTRS_CARRIERS[20]` (`per_country=False`) via `_merge_into("conversion", ...)`; our `conversion.merge_attrs` sums `date_sources` across kept countries and unions any `annual_proxy` mapping so the two branches compose cleanly.
- See `.coder/ledger/STANDING.md`, `CLAUDE.md`, `lsms_library/data_info.yml`, and country `_/CONTENTS.org` files (`Ethiopia`, `Niger`, `Afghanistan`, `Cambodia`, `China`, `India`, `Togo`).

## §3 Source evidence & invariants

- **`community_prices` survey (12 declaring countries):** Inspected all 12 `countries/*/_/data_scheme.yml` `community_prices` blocks (`Benin`, `Burkina_Faso`, `Ethiopia`, `EthiopiaRHS`, `GhanaLSS`, `Malawi`, `Mali`, `Niger`, `Nigeria`, `Senegal`, `Tanzania`, `Uganda`). None currently serves a `Year`, `Month`, or date column (adding one to wave builders would move cache hashes). Nigeria's `t` is already quarter-labelled (`'2010Q3'`, `'2011Q1'`, ...), separating calendar years; elsewhere `community_prices` converts via `fieldwork_midpoint` (where curated) or `wave_nominal`, and `attrs['conversion']['date_sources']` now discloses the exact count.
- **Pinned conversion test invariants:**
  - `interview_dates={}` forces `wave_nominal` (`tests/test_conversion.py:205`, `tests/test_gh1045_conversion_date_scope.py:176`).
  - Frames with no non-null household `i` do not call `Country(country).interview_date()` (`tests/test_gh1045_conversion_date_scope.py:324-328`).
  - `tests/test_gh2297_market_prices.py::test_the_guides_conversion_by_year` and `docs/guide/market-prices.md:74-97` explicitly existed as a temporary workaround until `#2334` was fixed (`GH #2334`, "Until then").
- **Curated documented fieldwork windows (`lsms_library/conversion/fieldwork_windows.yml`):** Every entry is an active configured monetary country and cites an exact held report/DDI/BID locator already verified in `countries/{C}/_/CONTENTS.org` or `population.yml` (`Cambodia 2019-20`, `Ethiopia 2018-19`, `Ethiopia 2021-22`, `India 1997-98`, `Niger 2011-12`, `Togo 2018`). Inert/unconfigured countries (`Afghanistan`) and multi-instrument multi-year folds (`China 1995-97`, `Ethiopia 2013-14`) are deliberately excluded.

## §4 Verification plan

- Confirm `0 / 601` country, `0 / 1642` wave, `0 / 55` `@build_transform`, and `0 / 38` `framework_imports_fingerprint` hashes move against `2d4c0b56fa35dd6d1dc0560ed81f38840a2b613e`.
- Run all existing conversion, market-price, attrs-carrier, and roster-derived-attrs tests plus new unit tests in `tests/test_gh2334_gh2197_conversion_dates.py` and `scripts/api_surface_audit.py`.

## §5 Reconciliation with #2221 and #2297

On 2026-12-27 the maintainer approved reconciling these date choices.
For the Ethiopia 2021–22 post-harvest visit preserve the annual 2022
proxy for 2014 timestamps. Keep the original dates and explicit date
maps. Count these rows under the automatic interview date and report
the annual exception separately. An undated row goes through the
fieldwork fallback, with its own count. In 74,718 food expenditure
rows this separates 201 annual exceptions from 58,969 undated amounts.

The Burkina Faso market release also records Year and Month. Use them
through the same declaration as Mali. Of 392,209 reported prices in
Burkina Faso and 175,352 in Mali, 333,172 and 158,944 respectively use
2022 factors instead of the earlier nominal 2021 fallback. The other
prices and unpriced slots keep their original treatment.

## §6 Independent checks and remaining source work

Tested all six conversion targets on the two markets by Country and
Feature. All 818,162 slots kept their keys and auxiliary fields. Exactly
492,116 of the 567,561 observed prices use a different rate. Missing
prices stay missing. The two public country orders agree by column name.

The household lookup check covered 148 waves in 38 countries. An eligible
interview median supplied 76 wave defaults and a documented window supplied
one more. The other 71 had no usable median or documented window. In 30
waves the default annual rate differs from the nominal wave-year rate.
Across the available sample tables those 30 waves include 3,803 undated
household records. Counts depend on which table the caller converts.
The read-time change preserved all 619 country and 2,648 wave fingerprints
in the combined development check.

Community price files need their own source review. For example, GhanaLSS
uses `YRINT` and `MOINT` in `_/glss_prices.py` to order repeat readings.
These fields are absent from the public table. Its fallback does not
establish the actual collection month. The new date declaration covers
`market_prices` only.
