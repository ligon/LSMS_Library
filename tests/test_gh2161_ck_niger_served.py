"""The Niger C/K decodes of 2026-12-22, on the served tables (GH #2161).

Maintainer ruling 2026-12-22 (C/K): three Niger 2011-12 values that became
a column maximum once the code above them was decoded were re-checked
against their peers and the questionnaire and read as codes.  Each test
builds the served table (``requires_s3``) and checks the decoded value is
gone and the next value is the maximum.  The decisions themselves, their
held cells and a synthetic decode are pinned in
``test_gh2161_census_code_values.py``.
"""
import warnings

import pandas as pd
import pytest


def _served(table):
    from lsms_library.country import Country
    with warnings.catch_warnings():
        warnings.simplefilter('ignore')
        return getattr(Country('Niger'), table)(waves=['2011-12'])


@pytest.mark.requires_s3
def test_cultivation_records_sub_parcel_98_is_missing():
    """as03bq05 = 98, household 6201's only Section 3B line: served NA,
    the line kept; the column maximum becomes 31."""
    df = _served('cultivation_records').reset_index()
    col = pd.to_numeric(df['as03bq05'], errors='coerce')
    assert not col.isin([98, 99]).any()
    assert col.max() == 31
    line = pd.to_numeric(df['hid'], errors='coerce').eq(6201)
    assert int(line.sum()) == 1 and col[line].isna().all()


@pytest.mark.requires_s3
def test_plot_inputs_998_carts_leave():
    """as02cq05a = 998 (hid 15312's manure): its line has no served value
    left and leaves the table; the 2011-12 Quantity maximum becomes 900."""
    df = _served('plot_inputs').reset_index()
    q = pd.to_numeric(df['Quantity'], errors='coerce')
    assert not q.isin([998, 999]).any()
    assert q.max() == 900


@pytest.mark.requires_s3
def test_assets_age_98_is_unknown():
    """ms07q04 = 98 (one simple bed): served NA, its row kept; the 2011-12
    Age maximum becomes 60."""
    df = _served('assets').reset_index()
    age = pd.to_numeric(df['Age'], errors='coerce')
    assert not age.isin([98, 99]).any()
    assert age.max() == 60
