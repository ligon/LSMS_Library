"""Burkina Faso 2021-22 spells two purchase units differently (issue 1965).

``s07bq03b`` (consumption unit) and ``s07bq07b`` (last-purchase unit) label one
code book twice.  In both component files of 2021-22 the labels of codes 136
and 138 differ by a space: ``Sac (25 Kg)`` against ``Sac (25kg)``, ``Sac (50 Kg)``
against ``Sac (50kg)``.  ``ehcvm.unit_match`` compares folded labels and keeps
the space, so a purchase in the consumption's own sack was served with
Expenditure NA.  The wave's ``LastPurchaseUnitCode`` formatter puts s07bq07b on
s07bq03b's spelling, as Togo and Guinea-Bissau 2021-22 do.
"""
import importlib.util

import numpy as np
import pandas as pd
import pytest

from lsms_library import ehcvm
from lsms_library.paths import countries_root


ROOT = countries_root() / 'Burkina_Faso' / '2021-22'
COMPONENTS = ('Panel/s07b_me_bfa2021.dta', 'Cross_Section/s07b_me_bfa2021.dta')
#: Rows whose unit and size CODES agree and whose labels did not match before
#: the formatter, per component file (issue 1965, measured 2026-12-17).
GAINED = {'Panel/s07b_me_bfa2021.dta': 1, 'Cross_Section/s07b_me_bfa2021.dta': 6}


@pytest.fixture(scope='module')
def mapping():
    spec = importlib.util.spec_from_file_location(
        'bfa_2021_unit_spelling', ROOT / '_' / 'mapping.py')
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def test_the_two_spellings_of_a_sack_are_one_unit(mapping):
    fmt = mapping.LastPurchaseUnitCode
    assert fmt('Sac (25kg)') == 'Sac (25 Kg)'
    assert fmt('Sac (50kg)') == 'Sac (50 Kg)'
    # Every other value passes through unchanged, missing ones included.
    for value in ('Sac (25 Kg)', 'Sac (100 Kg)', 'Kg', 'Tas', '', None, np.nan, 136):
        out = fmt(value)
        assert out is value or (pd.isna(out) and pd.isna(value))

    consumed, size = ['Sac (25 Kg)', 'Sac (50 Kg)'], ['Taille unique'] * 2
    bought = ['Sac (25kg)', 'Sac (50kg)']
    assert not ehcvm.unit_match(consumed, size, bought, size).any()
    assert ehcvm.unit_match(consumed, size, [fmt(b) for b in bought], size).all()
    # A different sack stays a different unit.
    assert not ehcvm.unit_match(['Sac (25 Kg)'], ['Taille unique'],
                                [fmt('Sac (50kg)')], ['Taille unique']).any()


def test_the_formatter_is_wired_to_the_last_purchase_unit(mapping):
    """``Wave.column_mapping`` applies a mapping.py function named like a myvar."""
    import yaml
    spec = yaml.safe_load((ROOT / '_' / 'data_info.yml').read_text(encoding='utf-8'))
    myvars = spec['food_acquired']['myvars']
    assert myvars['LastPurchaseUnitCode'] == 's07bq07b'
    assert callable(getattr(mapping, 'LastPurchaseUnitCode', None))
    # The 2018-19 wave's two label sets are identical and need no formatter.
    spec_1819 = importlib.util.spec_from_file_location(
        'bfa_2018_unit_spelling', countries_root() / 'Burkina_Faso' / '2018-19' / '_' / 'mapping.py')
    mod = importlib.util.module_from_spec(spec_1819)
    spec_1819.loader.exec_module(mod)
    assert not hasattr(mod, 'LastPurchaseUnitCode')


@pytest.mark.requires_s3
@pytest.mark.parametrize('component', COMPONENTS)
def test_formatted_labels_agree_with_the_codes(mapping, component):
    """On both files, a formatted label match is a code match, row for row."""
    from lsms_library.local_tools import get_dataframe

    path = ROOT / 'Data' / component
    labels = get_dataframe(path)
    codes = get_dataframe(path, convert_categoricals=False)
    assert len(labels) == len(codes)
    cols = ['s07bq03b', 's07bq03c', 's07bq07b', 's07bq07c']
    c = {k: pd.to_numeric(codes[k], errors='coerce').to_numpy(dtype=float) for k in cols}
    with np.errstate(invalid='ignore'):
        by_code = ((c['s07bq03b'] == c['s07bq07b']) & (c['s07bq03c'] == c['s07bq07c']))
    raw = ehcvm.unit_match(labels['s07bq03b'], labels['s07bq03c'],
                           labels['s07bq07b'], labels['s07bq07c'])
    formatted = ehcvm.unit_match(labels['s07bq03b'], labels['s07bq03c'],
                                 labels['s07bq07b'].map(mapping.LastPurchaseUnitCode),
                                 labels['s07bq07c'])
    assert (formatted == by_code).all()
    gained = formatted & ~raw
    assert int(gained.sum()) == GAINED[component]
    assert not (raw & ~formatted).any()
    assert set(c['s07bq07b'][gained]) <= {136.0, 138.0}
