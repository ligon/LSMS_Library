"""GH #2782 on the released files: which Côte d'Ivoire 2021-22 input labels are lost, and what moved.

Needs credentials (``requires_s3``); skips only where a source file is not held.
"""
import pandas as pd
import pytest

import lsms_library as ll
from lsms_library import crop_expenditures as costs
from lsms_library.local_tools import get_dataframe
from lsms_library.paths import countries_root
from tests.served_data import held

pytestmark = [pytest.mark.requires_s3, pytest.mark.filterwarnings('ignore')]

COUNTRY, WAVE, BEFORE = 'CotedIvoire', '2021-22', '2018-19'
FLAG = 'Input_code_compromised'


@pytest.fixture(scope='module')
def served():
    with held(COUNTRY):
        return ll.Country(COUNTRY).plot_inputs()


@pytest.fixture(scope='module')
def round_(served):
    return served.xs(WAVE, level='t', drop_level=False)


@pytest.fixture(scope='module')
def geo():
    with held(COUNTRY):
        return ll.Country(COUNTRY).cluster_features()


def build(rows, geo, **kw):
    return costs.build(rows, None, geo, COUNTRY, rules=costs.Rules(), **kw)


def test_the_flag_marks_the_38_two_code_grids_of_the_file(round_):
    with held(COUNTRY):
        raw = get_dataframe(countries_root() / COUNTRY / WAVE / 'Data' / 's16b_me_civ2021.dta',
                            convert_categoricals=False)
    grid = raw.groupby(['grappe', 'menage']).s16bq01.agg(['size', 'count', 'nunique'])
    assert grid.value_counts().to_dict() == {(24, 24, 24): 7531, (1, 0, 0): 5396, (24, 24, 2): 38}
    lost = {f'E2_{int(g)}{int(m):03d}' for g, m in grid.index[grid['nunique'].eq(2)]}
    flag = round_[FLAG]
    assert set(round_.index.get_level_values('i')[flag.eq(True)]) == lost
    assert flag.value_counts(dropna=False).to_dict() == {False: 14582, True: 66}
    # 34 of the 66 never shared a key, so the grain warning says nothing of them.
    used = raw[raw.s16bq02.eq(1)].set_index(['grappe', 'menage'])
    used = used[used.index.isin(grid.index[grid['nunique'].eq(2)])].set_index(['s16bq01', 's16bq03b'], append=True)
    assert len(used) == 122 and (~used.index.duplicated(keep=False)).sum() == 34


def test_the_rows_keep_what_was_recorded(served, round_):
    assert len(served) == 25907 and served.index.is_unique
    paid = round_.Value_purchased.astype(float)
    lost = round_[FLAG].eq(True)
    assert (paid.notna().sum(), paid.sum()) == (9077, 600158765)
    assert (paid[lost].notna().sum(), paid[lost].sum()) == (39, 1324000)
    assert set(round_.index.get_level_values('input')[lost]) == {'Seed'}
    earlier = served.xs(BEFORE, level='t')
    assert (len(earlier), earlier.Value_purchased.astype(float).sum()) == (11259, 490070965)
    assert earlier[FLAG].isna().all()


def test_the_column_survives_every_read(served, round_):
    assert str(served[FLAG].dtype) == 'boolean'
    country = ll.Country(COUNTRY)
    pd.testing.assert_frame_equal(country.plot_inputs(waves=[WAVE]), round_)
    pd.testing.assert_frame_equal(country.plot_inputs(waves=[BEFORE]), served.xs(BEFORE, level='t', drop_level=False))
    # A request for 2018-19 alone on an empty cache is built from this frame only.
    earlier = country[BEFORE].plot_inputs()[FLAG]
    assert str(earlier.dtype) == 'boolean' and earlier.isna().all()
    feature = ll.Feature('plot_inputs')([COUNTRY])
    assert str(feature[FLAG].dtype) == 'boolean' and feature[FLAG].sum() == 66
    assert len(feature) == len(served)


def test_no_lost_label_supplies_or_receives_a_price(round_, geo):
    lost = round_[FLAG].eq(True).to_numpy()
    receipts, table = build(round_, geo, view='purchases'), build(round_, geo)
    assert receipts.Expenditure.sum() == table.Expenditure.sum() == 600158765
    marked = receipts.pair.eq('input_code_compromised')
    assert (len(receipts), marked.sum(), receipts.Expenditure[marked].sum()) == (9096, 39, 1324000)
    noted = table.Price_note.str.contains(costs.CODE_LOST).fillna(False)
    assert (len(table), noted.sum(), table.Quantity[noted].notna().sum()) == (16710, 69, 66)
    assert table[noted][['Price', 'Value', 'Price_source']].isna().all(axis=None)
    # The others are exactly what they would be had the lost rows never been there.
    pd.testing.assert_frame_equal(table[~noted], build(round_[~lost], geo))
    # The table of the country and that of Feature, which adds plot_id, agree.
    feature = ll.Feature('plot_inputs')([COUNTRY], waves=[WAVE]).droplevel('country')
    pd.testing.assert_frame_equal(build(feature, geo), table, check_index_type=False)


def test_what_the_exclusion_moves(round_, geo):
    """Against a build that trusts the lost labels, only seed values of this round move."""
    before = build(round_.assign(**{FLAG: False}), geo)
    after = build(round_, geo)
    assert before.index.equals(after.index)
    changed = before.Value.fillna(-1).ne(after.Value.fillna(-1))
    lost = after.Price_note.str.contains(costs.CODE_LOST).fillna(False)
    assert set(after.index.get_level_values('input')[changed]) == {'Seed'}
    assert before.Value[lost].notna().any() and after.Value[lost].isna().all()
    others = changed & ~lost
    assert (before.Value[lost].notna().sum(), round(before.Value[lost].sum())) == (42, 1828931)
    assert (others.sum(), before.Value[others].sum(), after.Value[others].sum()) == (93, 1856000, 1798000)
