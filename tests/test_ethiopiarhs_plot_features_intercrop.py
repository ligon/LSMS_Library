"""EthiopiaRHS 1994a: the intercrop answer keeps a row, and is never served (GH #2316).

``land1all.tab`` ``q21_7`` asks "Do you intercrop any crops on this plot?"; it
was served as ``Irrigated`` until GH #2316.  The GH #513 hook
(``ethiopiarhs.plot_features``) drops a zero-area row with no plot attribute
as a "land TOTAL" placeholder, and counted that answer as an attribute.  1994a
now reads it as ``_intercrop_q21_7``: the hook still counts it, and drops the
column before returning.  Synthetic frames; no data read.
"""
import importlib.util

import numpy as np
import pandas as pd

from lsms_library.paths import countries_root


def _erhs():
    spec = importlib.util.spec_from_file_location(
        'erhs_mod', countries_root() / 'EthiopiaRHS' / '_' / 'ethiopiarhs.py')
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def _frame():
    return pd.DataFrame({
        't': ['1994a'] * 4,
        'i': ['13_1', '13_1', '13_2', '13_3'],
        'plot_id': ['1', pd.NA, pd.NA, '1'],
        'Area': [0.5, 0.0, 0.0, 1.0],
        'AreaUnit': ['timad', pd.NA, pd.NA, 'timad'],
        'Tenure': ['owned', pd.NA, pd.NA, pd.NA],
        'SoilType': ['Lem', pd.NA, pd.NA, pd.NA],
        # Row 1 answers the intercrop question only; row 2 answers nothing.
        '_intercrop_q21_7': [False, True, np.nan, False],
    }).set_index(['t', 'i', 'plot_id'])


def test_intercrop_answer_keeps_a_zero_area_row_and_is_not_served():
    out = _erhs().plot_features(_frame())
    assert '_intercrop_q21_7' not in out.columns
    assert 'Irrigated' not in out.columns
    # Only the row with zero area and no answer at all is a placeholder.
    assert sorted(out.index.get_level_values('i')) == ['13_1', '13_1', '13_3']


def test_without_the_answer_the_zero_area_row_is_a_placeholder():
    """The config-only version of GH #2316 dropped such rows (17 in 1994a)."""
    out = _erhs().plot_features(_frame().drop(columns='_intercrop_q21_7'))
    assert sorted(out.index.get_level_values('i')) == ['13_1', '13_3']


def test_wave_config_reads_q21_7_privately_and_declares_no_irrigated():
    import yaml

    root = countries_root() / 'EthiopiaRHS'
    info = yaml.safe_load((root / '1994a' / '_' / 'data_info.yml').read_text())
    myvars = info['plot_features']['myvars']
    assert myvars['_intercrop_q21_7'][0] == 'q21_7'
    assert 'Irrigated' not in myvars
    class Loader(yaml.SafeLoader):
        pass

    # data_scheme.yml tags panel_ids ``!make``.
    Loader.add_multi_constructor('!', lambda loader, tag, node: None)
    scheme = yaml.load((root / '_' / 'data_scheme.yml').read_text(), Loader=Loader)
    assert 'Irrigated' not in scheme['Data Scheme']['plot_features']
