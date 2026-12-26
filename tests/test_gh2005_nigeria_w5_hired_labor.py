"""Nigeria 2023-24 ``plot_labor``: hired days alone, no weekly figure (GH #2005).

The post-harvest form asks workers and the days of ONE typical hired worker
since the last interview, so workers x days is a total.  It asks family members
their days PER WEEK and gives no number of weeks, so there is no family total.
The config tier runs on made-up rows; the delivered tier compares the served
table with the released files.
"""
import numpy as np
import pandas as pd
import pytest

from lsms_library.countries.Nigeria._ import nigeria as ng
from lsms_library.derivations import records_for, union_keys
from lsms_library.labor_days import WORKERS_TIMES_DAYS

KEY = 'Nigeria::plot_labor::w5-hired-since-last-phone-call'
PRODUCT_KEY = '::plot_labor::workers-times-days'
FAMILY_KEY = 'Nigeria::plot_labor::w5-family-days-per-week'
T = '2024Q1'


def _hired(**cells):
    row = {f'sa2bq{q}_{k}': np.nan for q in (2, 3, 5) for k in (1, 2, 3)}
    row.update({f'sa2bq1_{k}': 0 for k in (1, 2, 3)}, hhid=10005, plotid=1)
    return {**row, **cells}


@pytest.fixture
def hired():
    return pd.DataFrame([
        _hired(sa2bq2_1=3.0, sa2bq3_1=4.0, sa2bq5_1=2000.0,
               sa2bq2_3=2.0, sa2bq3_3=5.0, sa2bq5_3=500.0),
        _hired(plotid=2, sa2bq2_2=6.0, sa2bq3_2=1.0, sa2bq5_2=1000.0),
        _hired(plotid=3),
    ])


@pytest.fixture
def roster():
    return pd.DataFrame({'hhid': [10005] * 4, 'plotid': [1, 2, 3, 4], 'mm_plot': [2, 1, 2, 1],
                         'last_interview_plot': ['August 21, 2023', 'December 12 2023'] * 2})


@pytest.fixture
def cover():
    return pd.DataFrame({'hhid': [10005], 'ppVisitDate': ['August 21, 2023'],
                         'ppVisitDate2': ['2023-08-21']})


def test_days_are_workers_times_days_and_pay_is_that_times_the_rate(hired, roster, cover):
    out = ng.derive_w5_hired_labor(hired, roster, cover)
    assert list(out.index) == [(T, '10005', '1', 'Farm-level', 'hired'),
                               (T, '10005', '2', 'Farm-level', 'hired')]
    assert out.PersonDays.tolist() == [3 * 4 + 2 * 5, 6]
    assert out.Wage.tolist() == [3 * 4 * 2000 + 2 * 5 * 500, 6000]


def test_only_a_plot_of_the_phone_study_carries_the_window_key(hired, roster, cover):
    out = ng.derive_w5_hired_labor(hired, roster, cover)
    assert out.Derivation.tolist() == [PRODUCT_KEY, union_keys([KEY, PRODUCT_KEY])]
    # The key marks the window.  It changes no number.
    other = ng.derive_w5_hired_labor(hired, roster.assign(mm_plot=2), cover)
    assert other.Derivation.eq(PRODUCT_KEY).all()
    pd.testing.assert_frame_equal(out[['PersonDays', 'Wage']], other[['PersonDays', 'Wage']])


@pytest.mark.parametrize('unread', ['ppVisitDate', 'ppVisitDate2'])
def test_a_study_plot_dated_from_the_planting_visit_has_no_window_key(hired, roster, cover, unread):
    """Household 189131: in the phone study, and its date is the planting visit."""
    roster = roster.assign(last_interview_plot='August 21, 2023')
    out = ng.derive_w5_hired_labor(hired, roster, cover.assign(**{unread: ''}))
    assert out.Derivation.eq(PRODUCT_KEY).all()


@pytest.mark.parametrize('broken', [
    lambda r: r[r.plotid != 2],
    lambda r: r.assign(mm_plot=r.mm_plot.where(r.plotid != 2)),
    lambda r: r.assign(mm_plot=r.mm_plot.where(r.plotid != 2, 9)),
    lambda r: r.assign(last_interview_plot=''),
], ids=['plot not in the roster', 'blank', 'other code', 'no date'])
def test_a_plot_with_an_unknown_window_is_refused(hired, roster, cover, broken):
    with pytest.raises(ValueError, match='no start date'):
        ng.derive_w5_hired_labor(hired, broken(roster), cover)


@pytest.mark.parametrize('broken', [
    lambda c: c.assign(hhid=10006),
    lambda c: c.assign(ppVisitDate='', ppVisitDate2=''),
], ids=['household not in the cover file', 'no visit date'])
def test_a_study_plot_with_no_planting_visit_is_refused(hired, roster, cover, broken):
    with pytest.raises(ValueError, match='1 hired plots have no start date'):
        ng.derive_w5_hired_labor(hired, roster, broken(cover))


def test_a_repeated_plot_is_refused(hired, roster, cover):
    with pytest.raises(pd.errors.MergeError):
        ng.derive_w5_hired_labor(hired, pd.concat([roster, roster]), cover)


@pytest.mark.parametrize('date', ['August 21, 2023', 'September 1, 2023'])
def test_a_repeated_household_is_refused_by_file_and_release(hired, roster, cover, date):
    with pytest.raises(ValueError, match='Household/secta_harvestw5.*GHSP-W5_v02_M.*on 1 rows'):
        ng.derive_w5_hired_labor(hired, roster, pd.concat([cover, cover.assign(ppVisitDate=date)]))


@pytest.mark.parametrize('column', ['mm_plot', 'ppVisitDate2'])
def test_a_missing_column_shared_by_both_releases_is_not_attributed_to_v03(
        hired, roster, cover, column):
    with pytest.raises(KeyError, match=column) as caught:
        ng.derive_w5_hired_labor(hired, roster.drop(columns=column, errors='ignore'),
                                  cover.drop(columns=column, errors='ignore'))
    assert 'v03' not in str(caught.value)


def test_release_v03_is_refused_by_file_and_release(hired, roster, cover):
    with pytest.raises(KeyError, match='secta1_harvestw5 has no last_interview_plot.*W5_v02_M.*v03'):
        ng.derive_w5_hired_labor(hired, roster.drop(columns='last_interview_plot'), cover)
    with pytest.raises(KeyError, match='secta_harvestw5 has no ppVisitDate[.].*W5_v02_M.*v03'):
        ng.derive_w5_hired_labor(hired, roster, cover.drop(columns='ppVisitDate'))


def test_the_reader_refuses_a_round_it_does_not_hold():
    with pytest.raises(KeyError, match='no W5 labour'):
        ng.inputs_w5_hired_since_last_phone_call(wave='2018-19')
    with pytest.raises(KeyError, match='no wave'):
        ng.plot_labor_inputs(wave='2023Q3')


def test_the_registry_names_both():
    records = records_for('Nigeria', 'plot_labor')
    assert records[KEY].rows == {'t': T, 'source': 'hired'}
    assert 'LOWER BOUND' in records[KEY].rule
    assert records[FAMILY_KEY].rows == 0
    assert ng.W5_HIRED_WINDOW_KEY == KEY
    assert ng.WORKERS_TIMES_DAYS_KEY == WORKERS_TIMES_DAYS == PRODUCT_KEY
    assert 'Nigeria' in records[PRODUCT_KEY]['countries']


# ---------------------------------------------------------------------------
# Delivered tier
# ---------------------------------------------------------------------------

#: (t, source) -> rows, person-days; 2016Q1's harvest questions alone (the rest
#: of that round: tests/test_nigeria_2015_16_plot_labor.py).
EARLIER = {
    ('2011Q1', 'family'): (5183, 517789),
    ('2011Q1', 'hired'): (3795, 51451),
    ('2011Q1', 'other'): (3183, 3552),
    ('2013Q1', 'family'): (5562, 479097),
    ('2013Q1', 'hired'): (5662, 52838),
    ('2013Q1', 'other'): (5588, 4068),
    ('2016Q1', 'family'): (5364, 260389),
    ('2016Q1', 'hired'): (5916, 35747),
    ('2016Q1', 'other'): (5915, 2582),
    ('2019Q1', 'family'): (7514, 173882),
    ('2019Q1', 'hired'): (4065, 72249),
    ('2019Q1', 'other'): (1640, 20721),
}


def _source(stem):
    from lsms_library.local_tools import get_dataframe
    return get_dataframe(ng._data_path('2023-24', f'Post Harvest Wave 5/{stem}.dta'),
                         convert_categoricals=False)


@pytest.fixture(scope='module')
def served():
    import lsms_library as ll
    try:
        return ll.Country('Nigeria').plot_labor()
    except FileNotFoundError as exc:                            # pragma: no cover
        pytest.skip(f'Nigeria/plot_labor unavailable: {exc!r}')


def _w5(served):
    return served[served.index.get_level_values('t') == T].droplevel('v')


@pytest.mark.requires_s3
def test_the_earlier_rounds_and_the_harvest_block(served):
    old = served[(served.index.get_level_values('t') != T)
                 & (served.index.get_level_values('stage') != 'field_management')]
    got = old.groupby(['t', 'source']).PersonDays.agg(['size', 'sum'])
    assert {k: tuple(v) for k, v in got.iterrows()} == EARLIER
    # The 2,123 W3 harvest pay calculations also carry the Wage key.
    # Neither W5-specific key belongs on an earlier plot.
    assert old.Derivation.dropna().value_counts().to_dict() == {
        '::plot_labor::weeks-times-days': 15507,
        '::plot_labor::member-day-sum': 22200,
        PRODUCT_KEY: 13154 - 2123,
        union_keys([PRODUCT_KEY, ng.W3_GROUP_PAY_KEY]): 2123,
        '::plot_labor::gate-zero': 7894,
    }
    assert old.Derivation.isna().sum() == 632


@pytest.mark.requires_s3
def test_every_hired_plot_is_served_once_at_the_recorded_numbers(served):
    raw = _source('Agriculture/secta2b_harvestw5')
    days = sum((raw[f'sa2bq2_{k}'] * raw[f'sa2bq3_{k}']).fillna(0) for k in (1, 2, 3))
    pay = sum((raw[f'sa2bq2_{k}'] * raw[f'sa2bq3_{k}'] * raw[f'sa2bq5_{k}']).fillna(0)
              for k in (1, 2, 3))
    want = pd.DataFrame({'PersonDays': days.to_numpy(), 'Wage': pay.to_numpy()},
                        index=pd.MultiIndex.from_arrays(
                            [raw.hhid.astype(int).astype(str), raw.plotid.astype(int).astype(str)],
                            names=['i', 'plot_id'])).sort_index()
    w5 = _w5(served)
    got = w5.reset_index().set_index(['i', 'plot_id'])[['PersonDays', 'Wage']].sort_index()
    assert len(got) == 3434 and got.PersonDays.sum() == 50136
    pd.testing.assert_frame_equal(got.astype(float), want.astype(float),
                                  check_index_type=False)


@pytest.mark.requires_s3
def test_no_family_and_no_exchange_row_is_served(served):
    """The weekly figures reach no row, under any source."""
    w5 = _w5(served)
    assert set(w5.index.get_level_values('source')) == {'hired'}
    family = _source('Agriculture/secta2a_harvestw5')
    only_family = (set(zip(family.hhid.astype(int).astype(str), family.plotid.astype(int).astype(str)))
                   - set(zip(*[_source('Agriculture/secta2b_harvestw5')[c].astype(int).astype(str)
                               for c in ('hhid', 'plotid')])))
    assert len(only_family) == 2607
    assert not only_family & set(zip(w5.index.get_level_values('i'),
                                     w5.index.get_level_values('plot_id')))


@pytest.mark.requires_s3
def test_the_short_windows_are_marked_and_their_answers_returned(served):
    import lsms_library as ll
    w5 = _w5(served)
    both = union_keys([KEY, PRODUCT_KEY])
    assert set(w5.Derivation) == {PRODUCT_KEY, both}
    marked = w5[w5.Derivation == both]
    assert len(marked) == 710 and marked.PersonDays.sum() == 8549
    other = w5[w5.Derivation == PRODUCT_KEY]
    assert len(other) == 2724 and other.PersonDays.sum() == 41587
    homes = [set(d.index.get_level_values('i')) for d in (marked, other)]
    assert [len(h) for h in homes] == [442, 1678] and len(homes[0] & homes[1]) == 21
    assert '189131' in homes[1] - homes[0]
    counts = served.attrs['derivations']['Nigeria']
    assert counts[PRODUCT_KEY]['rows'] == 13154 + 3434 + 3311
    assert counts[KEY]['rows'] == 710 and counts[FAMILY_KEY]['rows'] == 0

    c = ll.Country('Nigeria')
    raw = c.derivation_inputs(KEY)
    marked = marked.reorder_levels(raw.index.names).sort_index()
    assert raw.index.is_unique and set(raw.index) == set(marked.index)
    assert raw.mm_plot.eq(1).all()
    called, visit, visit2 = (ng._w5_date(raw[k]) for k in (
        'last_interview_plot', 'ppVisitDate', 'ppVisitDate2'))
    assert (called > visit).all() and (visit == visit2).all()
    rest = c.derivation_inputs(PRODUCT_KEY, wave=T).drop(raw.index)
    assert (ng._w5_date(rest.last_interview_plot) == ng._w5_date(rest.ppVisitDate)).all()
    end = _source('Household/secta_harvestw5').set_index('hhid').InterviewStart
    for rows, median in ((raw, 63.5), (rest, 188)):
        days = (pd.to_datetime(rows.hhid.map(end)).dt.normalize()
                - ng._w5_date(rows.last_interview_plot)).dt.days
        assert days.median() == median
    days = sum((raw[f'sa2bq2_{k}'] * raw[f'sa2bq3_{k}']).fillna(0) for k in (1, 2, 3))
    assert days.sort_index().tolist() == marked.PersonDays.tolist()

    weekly = c.derivation_inputs(FAMILY_KEY)
    assert len(weekly) == 14005 and weekly.sa2aq2.between(1, 7).all()
    assert set(weekly.index.get_level_values('source')) == {'family'}


@pytest.mark.requires_s3
def test_the_product_key_returns_the_answers_of_every_hired_row(served):
    import lsms_library as ll
    from lsms_library.labor_days import workers_times_days
    w5 = _w5(served)
    model = ll.Country('Nigeria')
    raw = model.derivation_inputs(PRODUCT_KEY, wave='2023-24')
    pd.testing.assert_frame_equal(raw, model.derivation_inputs(PRODUCT_KEY, wave=T),
                                  check_exact=True)
    # With all five rounds requested, W5 joins the other wide answers on
    # (t, i, plot_id). All its cells and rows must survive the concatenation.
    inputs = model.derivation_inputs(PRODUCT_KEY)
    assert set(inputs.index.get_level_values('t')) == {t for t, _ in EARLIER} | {T}
    merged = inputs.loc[inputs.index.get_level_values('t') == T, raw.columns]
    pd.testing.assert_frame_equal(merged, raw.droplevel(['stage', 'source']),
                                  check_exact=True, check_dtype=False)
    w5 = w5.reorder_levels(raw.index.names).sort_index()
    raw = raw.sort_index()
    assert raw.index.is_unique and raw.index.tolist() == w5.index.tolist()
    days = workers_times_days(raw[[f'sa2bq2_{k}' for k in (1, 2, 3)]],
                              raw[[f'sa2bq3_{k}' for k in (1, 2, 3)]])
    assert days.tolist() == w5.PersonDays.tolist()
