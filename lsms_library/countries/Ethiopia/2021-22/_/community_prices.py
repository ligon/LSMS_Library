#!/usr/bin/env python
"""Build community_prices for Ethiopia ESS 2021-22 (Wave 5; GAP C).

Item-level surveyed FOOD prices at (t, v, j, u) from the §10 community
price questionnaire (sect10b_com_w5).  Structure identical to W4: item
(cs10bq02) and unit (cs10bq03) value-LABELS carry a numeric code prefix
("1. Teff", "1. Kilogram") stripped by the shared helper; availability
gate cs10bq00 ("1. Yes" / "2. No") honored; bare Weight (cs10bq04) and
Price (cs10bq05).  v = ea_id (matches sample().v for W5).
Section 10A Q4 gives the price collection date on the Ethiopian calendar.
Year, Month and Day are its Gregorian components.
"""
import sys

import pandas as pd

sys.path.append('../../_/')
sys.path.append('../../../_/')
from lsms_library.calendars import ethiopian_to_gregorian
from lsms_library.local_tools import get_dataframe, to_parquet
from ethiopia import derive_ess10b_inferred_grams


def _price_dates(cover):
    """Date a price only from a unique, complete W5 cover (GH #2334, ledger §4)."""
    v = cover['ea_id'].astype('string').str.strip().rename('v')
    dates = cover[['cs10q04c', 'cs10q04b', 'cs10q04a']].set_index(v)
    dates = dates.loc[dates.index.notna() & ~dates.index.duplicated(keep=False)].dropna()
    # All dated covers give EC 2014. Read month numbers, since the value
    # labels starting with "September" would lose the Ethiopian day offset.
    rows = []
    for ea, year, month, day in dates.itertuples(name=None):
        if year != 2014 or month != int(month) or day != int(day):
            continue
        try:
            date = ethiopian_to_gregorian(int(year), int(month), int(day))
        except ValueError:
            continue
        rows.append((ea, date.year, date.month, date.day))
    return pd.DataFrame(rows, columns=['v', 'Year', 'Month', 'Day']).set_index('v').astype('Int64')


# GH #2632. Only the reviewed unit changes. Keep both quoted numbers.
df = derive_ess10b_inferred_grams('2021-22', '../Data/sect10b_com_w5.dta')
cover = get_dataframe('../Data/sect10a_com_w5.dta', convert_categoricals=False)
df = df.join(_price_dates(cover), on='v', how='left', validate='many_to_one')

assert len(df) > 0, "community_prices 2021-22 produced no rows"
to_parquet(df, 'community_prices.parquet')
