"""Nigeria 2015-16 ``plot_labor``: the whole post-harvest labour section.

The form (Section A2) lists up to EIGHT members per plot, where the 2010-11 and
2012-13 forms list four.  The config tier runs on made-up rows; the delivered
tier compares the served table with the released file.
"""
import numpy as np
import pandas as pd
import pytest

from lsms_library.countries.Nigeria._ import nigeria as ng
from lsms_library.derivations import union_keys
from lsms_library.labor_days import WORKERS_TIMES_DAYS

T = '2016Q1'


def _roster(slots, prefix='sa2q1', **cells):
    row = {f'{prefix}{let}{n}': np.nan for let in slots for n in (1, 2, 3)}
    return {**row, 'hhid': 10001, 'plotid': 1, **cells}


def test_members_five_to_eight_are_counted():
    raw = pd.DataFrame([_roster('abcdefgh', sa2q1a1=1, sa2q1a2=2, sa2q1a3=5,
                                sa2q1e1=6, sa2q1e2=3, sa2q1e3=4, sa2q1h1=9, sa2q1h2=1, sa2q1h3=7)])
    assert ng._family_days_wide(raw).tolist() == [10]
    assert ng._family_days_wide(raw, ng.W3_FAMILY_SLOTS).tolist() == [2 * 5 + 3 * 4 + 7]


def test_a_named_slot_the_file_lacks_is_refused():
    raw = pd.DataFrame([_roster('abcd', sa2q1a1=1, sa2q1a2=2, sa2q1a3=5)])
    with pytest.raises(KeyError, match='sa2q1e1'):
        ng._family_days_wide(raw, ng.W3_FAMILY_SLOTS)


def _field(**cells):
    row = {c: 0 for c in (*ng.W3_FIELD_HIRED[0], *ng.W3_FIELD_OTHER)}
    row.update({c: np.nan for c in (*ng.W3_FIELD_HIRED[1], *ng.W3_FIELD_PAY)})
    return {**_roster('abcdefgh', prefix='sa2q1b_'), **row, **cells}


def test_the_work_before_the_harvest_has_its_own_rows():
    raw = pd.DataFrame([_field(sa2q1b_a1=1, sa2q1b_a2=6, sa2q1b_a3=5, sa2q1b_h1=9, sa2q1b_h2=2, sa2q1b_h3=3,
                               sa2q1c=3, sa2q1d=4, sa2q1e=3000, sa2q1i=2, sa2q1j=1, sa2q1k=800,
                               sa2q1n_a=2, sa2q1n_c=1)])
    out = ng.at_labor_stage(ng.plot_labor_w3_field(T, raw), ng.LABOR_FIELD)
    assert out.index.names == ['t', 'i', 'plot_id', 'stage', 'source']
    got = out.droplevel(['t', 'i', 'plot_id', 'stage'])
    assert got.PersonDays.to_dict() == {'family': 6 * 5 + 2 * 3, 'hired': 3 * 4 + 2 * 1, 'other': 3}
    # "how much in TOTAL would you pay per day to the hired men": no worker count
    assert got.Wage.hired == 4 * 3000 + 1 * 800
    assert got.Derivation.hired == union_keys([WORKERS_TIMES_DAYS, ng.W3_GROUP_PAY_KEY])
    assert got.Wage.drop('hired').isna().all()


def test_a_wage_and_a_person_day_sum_require_different_pairs():
    raw = pd.DataFrame([
        _field(plotid=1, sa2q1c=2, sa2q1d=3),
        _field(plotid=2, sa2q1c=2, sa2q1d=3, sa2q1e=0),
        _field(plotid=3, sa2q1c=2, sa2q1f=np.nan, sa2q1g=3, sa2q1h=400),
    ])
    hired = ng.plot_labor_w3_field(T, raw).xs('hired', level='source')
    assert hired.Derivation.tolist() == [
        WORKERS_TIMES_DAYS, union_keys([WORKERS_TIMES_DAYS, ng.W3_GROUP_PAY_KEY]),
        ng.W3_GROUP_PAY_KEY]
    np.testing.assert_allclose(hired.Wage, [np.nan, 0, 1200])


def test_harvest_pay_is_the_whole_groups_only_where_the_form_says_so():
    raw = pd.DataFrame([_roster('abcdefgh', sa2q2=3, sa2q3=4, sa2q4=3000,
                                **dict.fromkeys(('sa2q5', 'sa2q6', 'sa2q7', 'sa2q8', 'sa2q9', 'sa2q10')))])
    pay = lambda **kw: ng.plot_labor_wide(T, raw, **kw).xs('hired', level='source').Wage.item()
    assert pay(group_pay=True) == 4 * 3000
    assert pay() == 3 * 4 * 3000                              # "average daily wage paid to men"


# ---------------------------------------------------------------------------
# Delivered tier
# ---------------------------------------------------------------------------

#: (stage, source) -> rows, rows above zero, person-days of 2015-16.
ROUND = {
    ('field_management', 'family'): (5641, 5640, 548092),
    ('field_management', 'hired'): (5916, 3308, 65148),
    ('field_management', 'other'): (5916, 730, 3349),
    ('harvesting', 'family'): (5364, 5362, 260389),
}


@pytest.fixture(scope='module')
def served():
    import lsms_library as ll
    return ll.Country('Nigeria').plot_labor()


@pytest.mark.requires_s3
def test_the_stages_by_round(served):
    stages = served.reset_index().groupby('t').stage.agg(lambda s: tuple(sorted(set(s))))
    assert stages.to_dict() == {
        '2011Q1': ('harvesting',), '2013Q1': ('harvesting',),
        '2016Q1': ('field_management', 'harvesting'),
        '2019Q1': ('Farm-level',), '2024Q1': ('Farm-level',)}
    assert served.index.is_unique


@pytest.mark.requires_s3
def test_the_round_adds_up_to_the_released_file(served):
    w3 = served.xs(T, level='t')
    days = w3.groupby(['stage', 'source']).PersonDays
    got = pd.DataFrame({'n': days.size(), 'pos': days.apply(lambda s: (s > 0).sum()), 'sum': days.sum()})
    assert {k: tuple(got.loc[k]) for k in ROUND} == ROUND


@pytest.mark.requires_s3
def test_the_shared_table_keeps_both_stages(served):
    import lsms_library as ll
    f = ll.Feature('plot_labor')(['Nigeria'])
    assert len(f) == len(served) and f.PersonDays.sum() == served.PersonDays.sum()
    assert set(f.index.get_level_values('stage')) == {'field_management', 'harvesting', 'Farm-level'}


@pytest.mark.requires_s3
def test_group_pay_replays_from_both_question_blocks(served):
    import lsms_library as ll
    country = ll.Country('Nigeria')
    data = country.derivation_inputs(ng.W3_GROUP_PAY_KEY)
    assert data.index.is_unique and set(data.index.get_level_values('t')) == {T}
    assert len(data.columns) == 12
    common = country.derivation_inputs('::plot_labor::workers-times-days', wave=T)
    pd.testing.assert_frame_equal(common[data.columns], data)
    paid = ((served.index.get_level_values('t') == T)
            & (served.index.get_level_values('source') == 'hired')
            & served.Wage.notna())
    marked = served.Derivation.str.contains(ng.W3_GROUP_PAY_KEY, regex=False, na=False)
    assert (paid == marked).all()
    for stage, pairs, total in [
            ('field_management', [('1d', '1e'), ('1g', '1h'), ('1j', '1k')], 57305793),
            ('harvesting', [('3', '4'), ('6', '7'), ('9', '10')], 28896180)]:
        terms = [data['sa2q' + d].astype(float) * data['sa2q' + p].astype(float)
                 for d, p in pairs]
        expected = pd.concat(terms, axis=1).sum(axis=1, min_count=1)
        hired = served.xs((T, stage, 'hired'), level=['t', 'stage', 'source'])
        wage = hired.Wage.droplevel('v').astype(float)
        expected = expected.droplevel('t')
        assert expected.index.difference(wage.index).empty
        assert wage.index.difference(expected.index).empty
        pd.testing.assert_series_equal(wage, expected.reindex(wage.index),
                                       check_names=False, check_exact=True)
        assert wage.sum() == total


@pytest.mark.requires_s3
def test_high_reports_are_visible_in_inputs_and_uncapped_in_totals(served):
    import lsms_library as ll
    data = ll.Country('Nigeria').derivation_inputs('::plot_labor::weeks-times-days',
                                                  wave='2015-16')
    for prefix, stage, slots, plots in [('sa2q1', 'harvesting', 61, 32),
                                        ('sa2q1b_', 'field_management', 210, 125)]:
        flags = []
        total = 0
        for letter in 'abcdefgh':
            stem = prefix + letter
            days = data[stem + '3'].astype('Float64')
            weeks = data[stem + '2'].astype('Float64')
            reported = (weeks.fillna(1) * days).where(data[stem + '1'].notna())
            flag = data[stem + '_over_180_days']
            pd.testing.assert_series_equal(flag, reported.gt(180), check_names=False)
            flags.append(flag)
            total += reported.sum()
        mask = pd.concat(flags, axis=1)
        assert mask.sum().sum() == slots and mask.any(axis=1).sum() == plots
        family = served.xs((T, stage, 'family'), level=['t', 'stage', 'source'])
        assert family.PersonDays.sum() == total


@pytest.mark.requires_s3
def test_a_household_total_adds_both_stages(served):
    from lsms_library.transformations import total_labor_days
    total = total_labor_days(served)
    assert total.index.names == ['t', 'i']
    assert total.xs(T, level='t').Total_labor_days.sum() == served.xs(T, level='t').PersonDays.sum()
