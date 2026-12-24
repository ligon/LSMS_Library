# Formatting Functions for CotedIvoire
import numpy as np
import pandas as pd
import lsms_library.local_tools as tools


def i(value):
    '''
    Formatting household id: concatenate grappe + zero-padded menage.
    Compound key [grappe, menage] -> string like "1001001".
    '''
    return tools.format_id(value.iloc[0]) + tools.format_id(value.iloc[1], zeropadding=3)


# GH #1562: the 2018-19 shocks hook and its coping labels moved to
# 2018-19/_/mapping.py, so an edit to them re-warms that wave alone, not every
# CotedIvoire table (this module is in every table's input hash).  2021-22 has
# its own hook.


def interview_date(df):
    """Melt EHCVM per-visit interview start/end timestamps onto a `visit`
    index. q23/q24/q25 a/b = visit 1/2/3 start/end -> int_start/int_end[_v2/_v3].
    Delegates to local_tools.melt_visit_intervals -> 'Interview start' /
    'Interview end'; collapsing `visit` with `first` reproduces the legacy
    single-date table."""
    return tools.melt_visit_intervals(df)


def plot_labor_inputs(wave=None):
    """``inputs`` of the ``::plot_labor::`` entries for Cote d'Ivoire (GH #2142):
    ``lsms_library.labor_days.ehcvm_labor_inputs`` for each built wave."""
    from lsms_library.labor_days import ehcvm_labor_inputs
    if wave is not None and str(wave) != '2018-19':
        raise KeyError(f"Cote d'Ivoire plot_labor is built for 2018-19 only, not {wave!r}")
    return ehcvm_labor_inputs('CotedIvoire/2018-19/Data/Menage/s16a_me_CIV2018.dta', '2018-19', i)
