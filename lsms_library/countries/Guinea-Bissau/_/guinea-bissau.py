# Formatting Functions for Guinea-Bissau
import pandas as pd
import numpy as np
import lsms_library.local_tools as tools


def i(value):
    '''Formatting household id from (grappe, menage).'''
    if isinstance(value, (pd.Series, np.ndarray, list, tuple)):
        return tools.format_id(value.iloc[0]) + '0' + tools.format_id(value.iloc[1], zeropadding=2)
    return tools.format_id(value)


def interview_date(df):
    """Melt EHCVM per-visit interview start/end timestamps onto a `visit`
    index. q23/q24/q25 a/b = visit 1/2/3 start/end -> int_start/int_end[_v2/_v3].
    Delegates to local_tools.melt_visit_intervals -> 'Interview start' /
    'Interview end'; collapsing `visit` with `first` reproduces the legacy
    single-date table."""
    return tools.melt_visit_intervals(df)


def plot_labor_inputs(wave=None):
    """``inputs`` of the ``::plot_labor::`` entries for Guinea-Bissau (GH #2142):
    ``lsms_library.labor_days.ehcvm_labor_inputs`` for each built wave."""
    from lsms_library.labor_days import ehcvm_labor_inputs
    if wave is not None and str(wave) != '2018-19':
        raise KeyError(f"Guinea-Bissau plot_labor is built for 2018-19 only, not {wave!r}")
    return ehcvm_labor_inputs('Guinea-Bissau/2018-19/Data/s16a_me_gnb2018.dta', '2018-19', i)
