"""Build plot_labor for Senegal EHCVM 2021-22 (GH #2774).

Source: s16a_me_sen2021.dta.  The questions, columns and rules are 2018-19's
(see ../../2018-19/_/plot_labor.py and senegal.plot_labor_for_wave).

This wave alone has answers of exactly 9,999: 35 of pay on 17 plots and one of
family days.  The read decodes them as missing (_/missing_codes.yml).  The total
they belong to, Wage or family PersonDays, is NA and the row carries
Senegal::plot_labor::pay-9999-missing or ::family-days-9999-missing.
"""
import sys

sys.path.append('../../_/')
import pandas as pd

from lsms_library.local_tools import get_dataframe, to_parquet
from lsms_library.missing_codes import collect_masks
from senegal import labor_columns, plot_labor_for_wave


with collect_masks() as masks:
    src = get_dataframe('../Data/s16a_me_sen2021.dta', convert_categoricals=False)
family, _, _, pay = labor_columns(src.columns)


def decoded(cells):
    """The rows where the read decoded one of *cells* as missing."""
    assert not src[cells].eq(9999).any(axis=None), 'plot_labor 2021-22: a 9,999 was not decoded'
    out = pd.Series(False, index=src.index)
    for mask in masks:
        out |= mask.reindex(index=src.index, columns=cells, fill_value=False).any(axis=1)
    return out


df = plot_labor_for_wave('2021-22', src, decoded(pay), decoded(family))

assert df.index.is_unique, 'Non-unique (t, i, plot_id, source) index in plot_labor 2021-22'
assert len(df) > 0, 'plot_labor 2021-22 produced no rows'

to_parquet(df, 'plot_labor.parquet')
