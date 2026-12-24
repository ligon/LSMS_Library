"""farm_participation for the panel countries (GH #2211): the shared builder's
cross-file routing, and Malawi's agriculture form and IHS2, Uganda and Nigeria.

``tests/test_farm_participation.py`` holds the builder, the registration and the
first four countries.  Tiers as there: synthetic, config, and data-gated
(``requires_s3``) counts of what each country delivers.
"""
from __future__ import annotations

import pandas as pd
import pytest

from lsms_library import farm_participation as fp

YES_NO = {'1': 'Yes', '2': 'No'}


def _screen(name, rows, labels=None):
    frame = pd.DataFrame([r for _, r in rows], index=pd.Index([i for i, _ in rows], name='i'))
    return fp.Screen(name, frame, labels or {})


COVER = _screen('GSEC19', [('a', {'q1': 1, 'q2': 1}), ('b', {'q1': 2, 'q2': 2}),
                           ('c', {'q1': 2, 'q2': 1}), ('d', {'q1': None, 'q2': None}),
                           ('e', {'q1': 1, 'q2': 1})],
                {'q1': YES_NO, 'q2': YES_NO})


def _one(module_rows, spine='abcde', **source):
    module = _screen('AGSEC1', module_rows, {'g': YES_NO})
    q = fp.Question('crops', 'season_1', 'agriculture-module',
                    (fp.Source('AG', 'g', **source),))
    df, counts = fp.build('2020', list(spine), {'S19': COVER, 'AG': module}, [q])
    flat = df.reset_index().set_index('i')
    return flat['Response'].to_dict(), flat['Routing'].to_dict(), counts


class TestRoutingFromAnotherFile:
    """A cover screen routes a household past a gate another file holds."""

    q1, q2 = ('S19', 'q1'), ('S19', 'q2')

    def test_absent_every_needs_every_no(self):
        got, routing, _ = _one([('a', {'g': 1})], absent=fp.route((self.q1, [2]), (self.q2, [2])),
                               absent_every=True)
        assert got == {'a': 'yes', 'b': 'not-asked', 'c': 'unobserved',
                       'd': 'unobserved', 'e': 'unobserved'}
        assert routing['b'] == 'GSEC19.q1 = 2 & GSEC19.q2 = 2'
        assert pd.isna(routing['c'])

    def test_absent_any(self):
        got, routing, _ = _one([('a', {'g': 2})], absent=fp.route((self.q1, [2])))
        assert got == {'a': 'no', 'b': 'not-asked', 'c': 'not-asked',
                       'd': 'unobserved', 'e': 'unobserved'}
        assert routing['c'] == 'GSEC19.q1 = 2'

    def test_an_unexplained_absence_is_unobserved_not_not_asked(self):
        """``()`` is not ``None``: only the latter reads the other file as a form."""
        assert set(_one([('a', {'g': 1})], absent=())[0].values()) == {'yes', 'unobserved'}
        got, routing, _ = _one([('a', {'g': 1})])
        assert got['e'] == 'not-asked' and routing['e'] == 'GSEC19'

    def test_a_blank_cell_reads_the_other_files_routing(self):
        rows = [(i, {'g': None}) for i in 'abcde'] + [('z', {'g': None})]
        got, routing, counts = _one(rows, skip=fp.route((self.q1, [2])),
                                    ask=fp.route((self.q1, [1])), absent=())
        assert got == {'a': 'no-answer', 'b': 'not-asked', 'c': 'not-asked',
                       'd': 'unobserved', 'e': 'no-answer', 'z': 'unobserved'}
        assert routing['b'] == 'GSEC19.q1 = 2'
        assert counts == {'cover': 5, 'outside_cover': 1}

    def test_an_answer_is_served_whatever_the_routing_says(self):
        got, _, _ = _one([('b', {'g': 1})], skip=fp.route((self.q1, [2])), absent=())
        assert got['b'] == 'yes'

    def test_a_missing_routing_variable_or_screen_is_refused(self):
        with pytest.raises(ValueError, match="GSEC19 lacks"):
            _one([('a', {'g': 1})], absent=fp.route((('S19', 'nope'), [2])))
        with pytest.raises(ValueError, match='no screen'):
            _one([('a', {'g': 1})], skip=fp.route((('S20', 'q1'), [2])))

    def test_the_season_may_sit_in_another_file(self):
        roster = _screen('sec_n', [('a', {'n02': 1})], {'n02': {'1': '2002/03'}})
        gate = _screen('Filters', [('a', {'o01': 1})], {'o01': YES_NO})
        q = fp.Question('crops', 'rainy', 'agriculture-module',
                        (fp.Source('F', 'o01', season_var=('N', 'n02')),))
        df, _ = fp.build('2004-05', ['a'], {'F': gate, 'N': roster}, [q])
        assert df['Season'].tolist() == ['2002/03']


def test_copies_may_leave_a_cell_blank_but_not_contradict():
    left = _screen('L', [('a', {'x': 1}), ('b', {'x': None})])
    right = _screen('R', [('a', {'x': 1}), ('b', {'x': 2})])
    with pytest.raises(ValueError, match='1 of 2'):
        fp.assert_copies_equal(left, right, [('x', 'x')])
    assert fp.assert_copies_equal(left, right, [('x', 'x')], blank_ok=True) == 2
    wrong = _screen('R', [('a', {'x': 2}), ('b', {'x': 2})])
    with pytest.raises(ValueError, match='1 of 2'):
        fp.assert_copies_equal(left, wrong, [('x', 'x')], blank_ok=True)
