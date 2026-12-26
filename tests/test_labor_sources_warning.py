"""``total_labor_days`` says when a round has no family days (GH #2005)."""
import warnings

import pandas as pd
import pytest

from lsms_library import transformations as tr

W = tr.LaborSourceCoverageWarning


def _frame(rows, country=None, names=('t', 'i', 'plot_id', 'source')):
    out = pd.DataFrame([r[-1] for r in rows], columns=['PersonDays'],
                       index=pd.MultiIndex.from_tuples([r[:-1] for r in rows], names=names))
    if country:
        out.attrs['country'] = country
    return out


FULL = [('w1', 'a', '1', 'family', 5.0), ('w1', 'a', '1', 'hired', 2.0)]
HIRED = [('w2', 'a', '1', 'hired', 3.0), ('w2', 'b', '1', 'other', 4.0)]


def _caught(frame, fn=tr.total_labor_days):
    with warnings.catch_warnings(record=True) as seen:
        warnings.simplefilter('always')
        out = fn(frame)
    return out, [w for w in seen if issubclass(w.category, W)]


def test_the_round_the_country_and_the_sources_are_named():
    out, seen = _caught(_frame(FULL + HIRED, 'Atlantis'))
    assert len(seen) == 1
    assert seen[0].message.rounds == {('Atlantis', 'w2'): ('hired', 'other')}
    text = str(seen[0].message)
    assert 'Atlantis w2 (hired, other only)' in text and 'w1' not in text
    assert seen[0].filename == __file__
    # The numbers are the plain sum.
    assert out.Total_labor_days.to_dict() == {('w1', 'a'): 7.0, ('w2', 'a'): 3.0, ('w2', 'b'): 4.0}


def test_a_complete_round_is_silent():
    assert not _caught(_frame(FULL, 'Atlantis'))[1]


def test_a_family_answer_of_zero_is_an_answer_and_a_blank_is_none():
    zero = [('w1', 'a', '1', 'family', 0.0), ('w1', 'a', '1', 'hired', 2.0)]
    blank = [('w1', 'a', '1', 'family', float('nan')), ('w1', 'a', '1', 'hired', 2.0)]
    assert not _caught(_frame(zero))[1]
    assert _caught(_frame(blank))[1][0].message.rounds == {(None, 'w1'): ('hired',)}


def test_a_round_without_any_days_has_no_total_and_no_warning():
    out, seen = _caught(_frame([('w1', 'a', '1', 'hired', float('nan'))]))
    assert out.empty and not seen


@pytest.mark.parametrize('origin', [None, pd.NA, float('nan')])
def test_missing_country_metadata_keeps_the_sum_and_omits_the_label(origin):
    data = _frame(HIRED)
    data.attrs['country'] = origin
    out, seen = _caught(data)
    assert out.Total_labor_days.sum() == 7
    assert seen[0].message.rounds == {(None, 'w2'): ('hired', 'other')}
    assert 'in w2' in str(seen[0].message)


def test_only_rows_that_enter_a_household_sum_count_as_coverage():
    rows = [('w1', None, '1', 'family', 2.0), (None, 'b', '1', 'hired', 4.0)]
    empty, seen = _caught(_frame(rows))
    assert empty.empty and not seen
    out, seen = _caught(_frame(rows + [('w1', 'a', '1', 'hired', 3.0)]))
    assert out.Total_labor_days.to_dict() == {('w1', 'a'): 3.0}
    assert seen[0].message.rounds == {(None, 'w1'): ('hired',)}


@pytest.mark.parametrize('column', [False, True])
def test_pooled_countries_are_judged_apart(column):
    """Atlantis' family days do not stand in for Utopia's in the same round."""
    rows = [('Atlantis', *r) for r in FULL] + [('Utopia', 'w1', 'a', '1', 'hired', 1.0)]
    frame = _frame(rows, names=('country', 't', 'i', 'plot_id', 'source'))
    if column:
        frame = frame.reset_index('country')
    frame.attrs['country'] = 'stale'
    out, seen = _caught(frame)
    assert out.Total_labor_days.to_dict() == {('Atlantis', 'w1', 'a'): 7.0,
                                              ('Utopia', 'w1', 'a'): 1.0}
    assert len(seen) == 1
    assert seen[0].message.rounds == {('Utopia', 'w1'): ('hired',)}


def test_the_single_source_totals_do_not_warn():
    frame = _frame(FULL + HIRED)
    assert not _caught(frame, tr.total_hired_labor_days)[1]
    assert not _caught(frame, tr.total_family_labor_days)[1]


@pytest.mark.requires_s3
@pytest.mark.parametrize('country, source, without, complete', [
    ('Nigeria', 'hired', ['2024Q1'], '2019Q1'),
    ('Uganda', 'hired', ['2018-19'], '2019-20'),
    # Section 9 has person-days for exchange labour only; hired is a Cost.
    ('GhanaLSS', 'exchange', ['1987-88', '1988-89'], None),
])
def test_the_known_rounds_warn_and_a_complete_one_does_not(country, source, without, complete):
    import lsms_library as ll
    c = ll.Country(country)
    every = c.plot_labor()
    out, seen = _caught(every)
    assert len(seen) == 1
    assert seen[0].message.rounds == {(country, t): (source,) for t in without}
    pd.testing.assert_series_equal(
        out.Total_labor_days,
        every.PersonDays.dropna().groupby(['t', 'i']).sum().sort_index(),
        check_names=False, check_dtype=False)
    assert _caught(c.plot_labor(waves=without[:1]))[1][0].message.rounds == {
        (country, without[0]): (source,)}
    if complete:
        assert not _caught(c.plot_labor(waves=[complete]))[1]
