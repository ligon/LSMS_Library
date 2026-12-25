"""farm_participation for the panel countries (GH #2211): the shared builder's
cross-file routing, and Malawi's agriculture form and IHS2, Uganda and Nigeria.

``tests/test_farm_participation.py`` holds the builder, the registration and the
first four countries.  Tiers as there: synthetic, config, and data-gated
(``requires_s3``) counts of what each country delivers.
"""
from __future__ import annotations

import ast

import pandas as pd
import pytest
import yaml

import lsms_library as ll
from lsms_library import farm_participation as fp
from lsms_library.paths import countries_root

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

    def test_every_copy_must_explain_a_missing_row(self):
        """A question released in two files is not-asked only where both routes say so."""
        empty = [_screen(n, [('a', {'g': 1})], {'g': YES_NO}) for n in ('one', 'two')]
        q = fp.Question('crops', 'season_1', 'agriculture-module',
                        (fp.Source('one', 'g', absent=fp.route((self.q1, [2]))),
                         fp.Source('two', 'g', absent=fp.route((self.q2, [2])))))
        df, _ = fp.build('2020', list('abc'), {'S19': COVER, 'one': empty[0], 'two': empty[1]}, [q])
        assert df.reset_index().set_index('i')['Response'].to_dict() == {
            'a': 'yes', 'b': 'not-asked', 'c': 'unobserved', 'd': 'unobserved',
            'e': 'unobserved'}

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


# ---------------------------------------------------------------------------
# config
# ---------------------------------------------------------------------------

def _scheme(country):
    loader = type('L', (yaml.SafeLoader,), {})
    loader.add_multi_constructor('!', lambda l, s, n: None)
    path = countries_root() / country / '_' / 'data_scheme.yml'
    return yaml.load(path.read_text(encoding='utf-8'), Loader=loader)


NIGERIA_ROUNDS = {'2010Q3', '2011Q1', '2012Q3', '2013Q1', '2015Q3', '2016Q1',
                  '2018Q3', '2019Q1', '2023Q3', '2024Q1'}
NIGERIA_SCRIPT = countries_root() / 'Nigeria' / '_' / 'farm_participation.py'


class TestRegistration:
    @pytest.mark.parametrize('country', ['Uganda', 'Nigeria'])
    def test_declared_like_the_other_countries(self, country):
        entry = _scheme(country)['Data Scheme']['farm_participation']
        assert entry['index'].replace(' ', '') == '(t,i,activity,reference,instrument,visit)'
        assert entry['materialize'] == 'make'
        assert set(entry) - {'index', 'materialize'} == set(fp.COLUMNS)

    def test_uganda_spine_names_the_waves_that_build(self):
        root = countries_root() / 'Uganda'
        scripts = {p.parent.parent.name for p in root.glob('*/_/farm_participation.py')}
        assert scripts == set(fp.load_spine(root)) and len(scripts) == 8

    def test_nigeria_is_one_country_script_over_ten_rounds(self):
        # The Makefile's text is pinned by reviewed digests, so there is no rule.
        root = countries_root() / 'Nigeria'
        assert not list(root.glob('*/_/farm_participation.py'))
        assert set(fp.load_spine(root)) == NIGERIA_ROUNDS
        assert 'farm_participation' in _scheme('Nigeria')['Country Fallback Scripts']
        assert 'farm_participation' not in (root / '_' / 'Makefile').read_text(encoding='utf-8')
        text = NIGERIA_SCRIPT.read_text(encoding='utf-8')
        assert '# LSMS_COUNTRY_FALLBACK: owned-output-v1' in text
        rounds = next(n for n in ast.parse(text).body
                      if isinstance(n, ast.Assign) and ast.unparse(n.targets[0]) == 'ROUNDS')
        assert len(rounds.value.elts) == len(NIGERIA_ROUNDS)


# ---------------------------------------------------------------------------
# data-gated
# ---------------------------------------------------------------------------

def _wave(cover, outside, not_interviewed, responses, disagreements=None):
    return {'cover': cover, 'outside_cover': outside, 'not_interviewed': not_interviewed,
            'households': cover + outside, 'responses': responses,
            'disagreements': disagreements or {}}


# As DELIVERED in tests/test_farm_participation.py: each wave's whole record,
# matched exactly.  Every served code was compared with its raw cell (2026-12-24).
DELIVERED = {
    'Uganda': {
        '2005-06': _wave(3123, 0, 0, {
            'cattle_and_pack_animals/12_months/agriculture-module/1': {
                'no': 1562, 'not-asked': 753, 'unobserved': 40, 'yes': 768},
            'crops/12_months/cover/1': {'no': 805, 'no-answer': 1, 'unobserved': 7, 'yes': 2310},
            'crops/season_pair/cover/1': {'no': 823, 'unobserved': 3, 'yes': 2297},
            'livestock_or_fishing/12_months/cover/1': {'no': 1296, 'unobserved': 3, 'yes': 1824},
            'poultry/3_months/agriculture-module/1': {
                'no': 899, 'no-answer': 16, 'not-asked': 753, 'unobserved': 23, 'yes': 1432},
            'small_animals/6_months/agriculture-module/1': {
                'no': 993, 'not-asked': 753, 'unobserved': 46, 'yes': 1331},
        }),
        '2009-10': _wave(2975, 0, 0, {
            'cattle_and_pack_animals/unstated/agriculture-module/1': {
                'no': 1510, 'no-answer': 6, 'not-asked': 529, 'unobserved': 23, 'yes': 907},
            'crops/season_1/agriculture-module/1': {
                'no': 67, 'no-answer': 9, 'not-asked': 529, 'unobserved': 77, 'yes': 2293},
            'crops/season_2/agriculture-module/2': {
                'no': 179, 'no-answer': 22, 'not-asked': 529, 'unobserved': 122, 'yes': 2123},
            'crops/unstated/cover/1': {'no': 615, 'no-answer': 19, 'yes': 2341},
            'livestock_or_fishing/unstated/cover/1': {'no': 982, 'no-answer': 19, 'yes': 1974},
            'poultry/unstated/agriculture-module/1': {
                'no': 859, 'no-answer': 5, 'not-asked': 529, 'unobserved': 23, 'yes': 1559},
            'small_animals/unstated/agriculture-module/1': {
                'no': 972, 'no-answer': 6, 'not-asked': 529, 'unobserved': 23, 'yes': 1445},
        }),
        '2010-11': _wave(2716, 0, 0, {
            'agriculture/unstated/cover/1': {'no': 508, 'yes': 2208},
            'cattle_and_pack_animals/12_months/agriculture-module/1': {
                'no': 1296, 'no-answer': 36, 'not-asked': 508, 'unobserved': 25, 'yes': 851},
            'crops/season_1/agriculture-module/1': {
                'no': 53, 'no-answer': 18, 'not-asked': 508, 'unobserved': 28, 'yes': 2109},
            'crops/season_2/agriculture-module/2': {
                'no': 130, 'no-answer': 49, 'not-asked': 508, 'unobserved': 119, 'yes': 1910},
            'poultry/3_months/agriculture-module/1': {
                'no': 769, 'no-answer': 35, 'not-asked': 508, 'unobserved': 25, 'yes': 1379},
            'small_animals/6_months/agriculture-module/1': {
                'no': 847, 'no-answer': 51, 'not-asked': 508, 'unobserved': 25, 'yes': 1285},
        }),
        '2011-12': _wave(2850, 57, 0, {
            'cattle_and_pack_animals/12_months/agriculture-module/1': {
                'no': 1452, 'unobserved': 630, 'yes': 825},
            'poultry/3_months/agriculture-module/1': {
                'no': 986, 'no-answer': 3, 'unobserved': 630, 'yes': 1288},
            'small_animals/12_months/agriculture-module/1': {
                'no': 937, 'unobserved': 630, 'yes': 1340},
        }),
        '2013-14': _wave(3119, 0, 0, {
            'cattle_and_pack_animals/12_months/agriculture-module/1': {
                'no': 1713, 'no-answer': 1, 'not-asked': 622, 'unobserved': 5, 'yes': 778},
            'crops/season_pair/cover/1': {'no': 673, 'yes': 2446},
            'livestock/12_months/cover/1': {'no': 1289, 'yes': 1830},
        }),
        '2015-16': _wave(3305, 72, 0, {
            'cattle_and_pack_animals/unstated/agriculture-module/1': {
                'no': 1894, 'no-answer': 1, 'not-asked': 640, 'unobserved': 47, 'yes': 795},
            'crops/season_pair/cover/1': {'no': 691, 'unobserved': 73, 'yes': 2613},
            'livestock/12_months/cover/1': {'no': 1389, 'unobserved': 73, 'yes': 1915},
            'poultry/unstated/agriculture-module/1': {
                'no': 1417, 'no-answer': 1, 'not-asked': 640, 'unobserved': 46, 'yes': 1273},
            'small_animals/unstated/agriculture-module/1': {
                'no': 1377, 'no-answer': 2, 'not-asked': 640, 'unobserved': 46, 'yes': 1312},
        }),
        '2018-19': _wave(3176, 66, 0, {
            'cattle_and_pack_animals/12_months/agriculture-module/1': {
                'no': 1086, 'no-answer': 33, 'not-asked': 1119, 'unobserved': 194, 'yes': 810},
            'crops/season_1/agriculture-module/2': {
                'no': 38, 'not-asked': 553, 'unobserved': 499, 'yes': 2152},
            'crops/season_2/agriculture-module/1': {
                'no': 215, 'no-answer': 8, 'not-asked': 553, 'unobserved': 229, 'yes': 2237},
            'crops/season_pair/cover/1': {'no': 553, 'unobserved': 67, 'yes': 2622},
            'livestock/12_months/cover/1': {
                'no': 1119, 'no-answer': 48, 'unobserved': 67, 'yes': 2008},
            'poultry/3_months/agriculture-module/1': {
                'no': 587, 'no-answer': 34, 'not-asked': 1119, 'unobserved': 195, 'yes': 1307},
            'small_animals/6_months/agriculture-module/1': {
                'no': 561, 'no-answer': 33, 'not-asked': 1119, 'unobserved': 195, 'yes': 1334},
        }),
        '2019-20': _wave(3098, 0, 0, {
            'cattle_and_pack_animals/12_months/agriculture-module/1': {
                'no': 1074, 'no-answer': 21, 'not-asked': 1091, 'unobserved': 28, 'yes': 884},
            'crops/season_1/agriculture-module/2': {
                'no': 66, 'no-answer': 29, 'not-asked': 569, 'unobserved': 55, 'yes': 2379},
            'crops/season_2/agriculture-module/1': {
                'no': 270, 'no-answer': 25, 'not-asked': 569, 'unobserved': 30, 'yes': 2204},
            'crops/season_pair/cover/1': {'no': 569, 'no-answer': 21, 'yes': 2508},
            'livestock/12_months/cover/1': {'no': 1091, 'no-answer': 21, 'yes': 1986},
            'poultry/3_months/agriculture-module/1': {
                'no': 658, 'no-answer': 21, 'not-asked': 1091, 'unobserved': 28, 'yes': 1300},
            'small_animals/6_months/agriculture-module/1': {
                'no': 561, 'no-answer': 21, 'not-asked': 1091, 'unobserved': 28, 'yes': 1397},
        }),
    },
    'Nigeria': {
        '2010Q3': _wave(4997, 0, 3, {
            'crops/since_year_start/plot-roster/1': {
                'no': 83, 'no-answer': 93, 'not-asked': 1647, 'unobserved': 61, 'yes': 3113},
            'crops/unstated/cover/1': {'no': 1798, 'no-answer': 26, 'yes': 3173},
            'land_not_cultivated/since_year_start/plot-roster/1': {
                'no': 2233, 'no-answer': 97, 'not-asked': 1647, 'unobserved': 61, 'yes': 959},
            'land_not_cultivated/unstated/cover/1': {'no': 3186, 'no-answer': 30, 'yes': 1781},
        }),
        '2011Q1': _wave(4917, 0, 22, {
            'fishing/since_last_interview/agriculture-module/1': {
                'no': 112, 'unobserved': 4751, 'yes': 54},
        }),
        '2012Q3': _wave(4746, 21, 113, {
            'agriculture/unstated/cover/1': {'no': 1524, 'unobserved': 21, 'yes': 3222},
            'crops/since_year_start/plot-roster/1': {
                'no': 158, 'no-answer': 4, 'not-asked': 1504, 'unobserved': 152, 'yes': 2949},
            'land_not_cultivated/since_year_start/plot-roster/1': {
                'no': 2313, 'no-answer': 2, 'not-asked': 1504, 'unobserved': 152, 'yes': 796},
            'land_not_cultivated/unstated/cover/1': {'no': 3967, 'unobserved': 21, 'yes': 779},
        }),
        '2013Q1': _wave(4770, 0, 84, {
            'fishing/since_last_interview/agriculture-module/1': {
                'no': 2975, 'unobserved': 1728, 'yes': 67},
        }),
        '2015Q3': _wave(4611, 0, 85, {
            'agriculture/unstated/cover/1': {'no': 1619, 'yes': 2992},
            'crops/current_season/plot-roster/1': {
                'no': 180, 'no-answer': 6, 'not-asked': 1595, 'yes': 2830},
            'land_not_cultivated/current_season/plot-roster/1': {
                'no': 2279, 'no-answer': 7, 'not-asked': 1595, 'yes': 730},
            'land_not_cultivated/unstated/cover/1': {'no': 3844, 'yes': 767},
        }),
        '2016Q1': _wave(4580, 0, 12, {
            'agriculture/unstated/cover/1': {'conflict': 1, 'no': 1683, 'yes': 2896},
            'fishing/12_months/agriculture-module/1': {'no': 2863, 'not-asked': 1674, 'yes': 43},
            'land_not_cultivated/unstated/cover/1': {'conflict': 8, 'no': 4044, 'yes': 528},
        }),
        '2018Q3': _wave(5053, 0, 210, {
            'crops/current_season/cover/1': {'no': 1539, 'yes': 3514},
            'land_not_cultivated_own_or_use/current_season/cover/1': {
                'no': 2398, 'no-answer': 1, 'yes': 2654},
            'livestock/12_months/cover/1': {'no': 2736, 'no-answer': 1, 'yes': 2316},
            'livestock_not_kept/current/cover/1': {'no': 4330, 'no-answer': 1, 'yes': 722},
        }),
        '2019Q1': _wave(4980, 0, 45, {
            'fishing/12_months/cover/1': {'no': 4826, 'yes': 154},
        }),
        '2023Q3': _wave(4771, 0, 296, {
            'crops/current_season/cover/1': {'no': 1369, 'yes': 3402},
            'crops/past_5_seasons/cover/1': {'no': 1655, 'yes': 3116},
            'crops/retro_1/cover/1': {'no': 205, 'not-asked': 1655, 'yes': 2911},
            'crops/retro_2/cover/1': {'no': 254, 'not-asked': 1655, 'yes': 2862},
            'crops/retro_3/cover/1': {'no': 260, 'not-asked': 1655, 'yes': 2856},
            'crops/retro_4/cover/1': {'no': 315, 'not-asked': 1655, 'yes': 2801},
            'crops/retro_5/cover/1': {'no': 352, 'not-asked': 1655, 'yes': 2764},
            'land_not_cultivated_own_or_use/current_season/cover/1': {'no': 1276, 'yes': 3495},
            'livestock/12_months/cover/1': {'no': 2833, 'yes': 1938},
            'livestock_not_kept/current/cover/1': {'no': 4069, 'yes': 702},
        }),
        '2024Q1': _wave(4717, 0, 54, {
            'fishing/12_months/cover/1': {'no': 4481, 'no-answer': 1, 'yes': 235},
        }),
    },
}

_BUILT = {}


def _delivered(country):
    """The served table, built once a session.  Skip ONLY where the microdata is
    absent: a refusal must fail the test (review of PR #2267, F2)."""
    if country not in _BUILT:
        try:
            _BUILT[country] = ll.Country(country).farm_participation()
        except FileNotFoundError as e:           # pragma: no cover - no microdata
            pytest.skip(f'{country} farm_participation: microdata not here: {e}')
    return _BUILT[country]


def _raw(path):
    from lsms_library.local_tools import get_dataframe
    return get_dataframe(str(countries_root() / path), convert_categoricals=False,
                         missing_codes=False)


@pytest.mark.requires_s3
@pytest.mark.parametrize('country', ['Uganda', 'Nigeria'])
def test_delivered(country):
    df = _delivered(country)
    assert df.index.is_unique
    assert df.index.get_level_values('v').notna().all()
    assert set(df['Response']) <= set(fp.RESPONSES)
    assert df['Retrospective'].notna().all()
    rec, want = df.attrs[fp.ATTRS_KEY][country], DELIVERED[country]
    assert set(rec) == set(want)
    for t in want:
        assert rec[t] == want[t], t


def _served_ids(ids, t):
    # a raw household id as Country('Uganda') serves it, after the panel crosswalk
    walk = ll.Country('Uganda').updated_ids.get(t, {})
    return {walk.get(i, i) for i in ids}


# The period each question names, compared with the printed forms (2026-12-24):
# every question of these countries that serves a Season, and no other.
SEASONS = {
    'Uganda': {
        ('2005-06', 'crops', 'season_pair'): {'2004 S2+2005 S1'},
        ('2009-10', 'crops', 'season_1'): {'2009 S1'},
        ('2009-10', 'crops', 'season_2'): {'2009 S2'},
        ('2010-11', 'crops', 'season_1'): {'2010 S1'},
        ('2010-11', 'crops', 'season_2'): {'2010 S2'},
        ('2013-14', 'crops', 'season_pair'): {'2013 S1+S2'},
        ('2015-16', 'crops', 'season_pair'): {'2014 S2+2015 S1'},
        ('2018-19', 'crops', 'season_pair'): {'2017 S2+2018 S1'},
        ('2018-19', 'crops', 'season_2'): {'2017 S2'},
        ('2018-19', 'crops', 'season_1'): {'2018 S1'},
        ('2019-20', 'crops', 'season_pair'): {'2018 S2+2019 S1'},
        ('2019-20', 'crops', 'season_2'): {'2018 S2'},
        ('2019-20', 'crops', 'season_1'): {'2019 S1'},
    },
    'Nigeria': {
        ('2010Q3', 'crops', 'since_year_start'): {'2010'},
        ('2010Q3', 'land_not_cultivated', 'since_year_start'): {'2010'},
        ('2012Q3', 'crops', 'since_year_start'): {'2012'},
        ('2012Q3', 'land_not_cultivated', 'since_year_start'): {'2012'},
        ('2018Q3', 'crops', 'current_season'): {'2018/19'},
        ('2018Q3', 'land_not_cultivated_own_or_use', 'current_season'): {'2018/19'},
        ('2023Q3', 'crops', 'current_season'): {'2023/24'},
        ('2023Q3', 'land_not_cultivated_own_or_use', 'current_season'): {'2023/24'},
        ('2023Q3', 'crops', 'retro_1'): {'2022/23'},
        ('2023Q3', 'crops', 'retro_2'): {'2021/22'},
        ('2023Q3', 'crops', 'retro_3'): {'2020/21'},
        ('2023Q3', 'crops', 'retro_4'): {'2019/20'},
        ('2023Q3', 'crops', 'retro_5'): {'2018/19'},
    },
}


@pytest.mark.requires_s3
@pytest.mark.parametrize('country', sorted(SEASONS))
def test_each_question_names_its_printed_season(country):
    flat = _delivered(country).reset_index()
    held = flat[flat['Season'].notna()]
    found = {key: set(rows) for key, rows in
             held.groupby(['t', 'activity', 'reference'])['Season']}
    assert found == SEASONS[country]
    # and every household that was asked carries it (2015Q3's form names no year)
    asked = flat[flat['Response'].isin(['yes', 'no', 'no-answer'])]
    keys = pd.MultiIndex.from_frame(asked[['t', 'activity', 'reference']])
    assert asked.loc[keys.isin(list(SEASONS[country])), 'Season'].notna().all()


@pytest.mark.requires_s3
def test_malawi_2004_05_seasons_are_the_households_own():
    # N02 names the last completed rainy season, R01 the last completed dry one
    from lsms_library.local_tools import format_id
    flat = _delivered('Malawi').reset_index()
    flat = flat[flat['t'].eq('2004-05') & flat['Response'].isin(['yes', 'no', 'no-answer'])]
    root = 'Malawi/2004-05/Data'
    for path, var, reference, counts in (
            ('sec_n', 'n02', 'rainy', {'2003/04': 5045, '2002/03': 4903}),
            ('Filters', 'r01', 'dimba', {'2003': 7950, '2004': 3300})):
        raw, labels = _raw(f'{root}/{path}.dta'), fp.read_labels(
            countries_root() / f'{root}/{path}.dta')[var]
        own = dict(zip(raw['case_id'].map(format_id),
                       raw[var].map(fp.code_str).map(labels)))
        gate = flat[flat['activity'].eq('crops') & flat['reference'].eq(reference)]
        served = gate.set_index('i')['Season'].astype('string')
        assert served.value_counts().to_dict() == counts
        want = pd.Series([own.get(i) for i in served.index], index=served.index, dtype='string')
        assert served.fillna('').equals(want.reindex(served.index).fillna(''))


@pytest.mark.requires_s3
def test_malawi_livestock_gate_routing_names_the_livestock_answer():
    flat = _delivered('Malawi').reset_index()
    gate = flat[flat['activity'].eq('livestock') & flat['instrument'].eq('agriculture-module')
                & flat['Routing'].notna()]
    assert {t: rows.value_counts().to_dict() for t, rows in gate.groupby('t')['Routing']} == {
        '2010-11': {'Full_Sample/Household/hh_mod_x.hh_x07 = 2': 1289,
                    'Full_Sample/Household/hh_mod_x.hh_x11 = 2': 581},
        '2013-14': {'HH_MOD_X_13.hh_x11 = 2': 781}}


# (agriculture form, link file, the sections by visit, id column, link questions,
# {gate: (activity, reference, blank after a Yes with a record, and without one)});
# the crop gates in the order of the visits
VISIT_RULE = {
    '2009-10': ('AGSEC1', 'GSEC1', 'AGSEC{}', 'HHID', ('h19q1', 'h19q2'), {
        'a4aq1': ('crops', 'season_1', 9, 20),
        'a4bq1': ('crops', 'season_2', 22, 46),
        'a6aq1': ('cattle_and_pack_animals', 'unstated', 3, 5),
        'a6bq1': ('small_animals', 'unstated', 3, 5),
        'a6cq1': ('poultry', 'unstated', 1, 5)}),
    '2018-19': ('AGSEC1', 'GSEC19', 'AGSEC{}', 'hhid', ('s19q01', 's19q02'), {
        'hh_crp2': ('crops', 'season_2', 8, 204),
        'hh_crp1': ('crops', 'season_1', 0, 448),
        'lvstck': ('cattle_and_pack_animals', '12_months', 33, 106),
        'hh_anm': ('small_animals', '6_months', 33, 106),
        'hh_plty': ('poultry', '3_months', 34, 106)}),
    '2019-20': ('Agric/agsec1', 'HH/gsec19', 'Agric/agsec{}', 'hhid', ('s19q01', 's19q02'), {
        'hh_crp2': ('crops', 'season_2', 25, 9),
        'hh_crp1': ('crops', 'season_1', 29, 34),
        'lvstck': ('cattle_and_pack_animals', '12_months', 21, 7),
        'hh_anm': ('small_animals', '6_months', 21, 7),
        'hh_plty': ('poultry', '3_months', 21, 7)}),
}


@pytest.mark.requires_s3
@pytest.mark.parametrize('t', sorted(VISIT_RULE))
def test_uganda_a_blank_gate_is_no_answer_only_with_a_record_of_its_visit(t):
    from lsms_library.countries.Uganda._.uganda import _format_agsec_hhid
    name, link_file, section, key, (crops, livestock), gates = VISIT_RULE[t]
    root = f'Uganda/{t}/Data'

    def read(path):
        frame = _raw(f'{root}/{path}.dta')
        return frame.set_index(_format_agsec_hhid(frame[key], t))
    form = read(name)
    link = read(link_file).reindex(form.index)
    first_gate, second_gate, *animals = gates
    case = str.lower if 'agsec' in section else str.upper

    def with_rows(n, v):
        rows = read(section.format(n + case(v)))
        if t == '2009-10':      # every parcel is listed in both visits' files
            parcel = f'a{n}{v.lower()}q{2 if n == "4" else 1}'
            rest = rows.drop(columns=['HHID', parcel])
            rows = rows[(rest.notna() & rest.astype(str).ne('')).any(axis=1)]
        return rows.index
    held = {v: set().union(*(with_rows(n, v) for n in '345')) for v in 'AB'}
    visited = {first_gate: form.index.isin(held['A']) | form[first_gate].notna(),
               second_gate: form.index.isin(held['B']) | form[second_gate].notna()}
    if t == '2009-10':      # the only one of the three whose cover names a visit
        visited[first_gate] |= link['visit'].eq(1)
        visited[second_gate] |= link['visit'].eq(2)
    # one animal gate answered shows that the page was used
    page = visited[first_gate] | form[animals].notna().any(axis=1)
    flat = _delivered('Uganda').reset_index()
    flat = flat[flat['t'].eq(t) & flat['instrument'].eq('agriculture-module')]
    for var, (activity, reference, kept, unseen) in gates.items():
        blank = form[var].isna() & link[livestock if var in animals else crops].eq(1)
        record = visited.get(var, page)
        gate = flat[flat['activity'].eq(activity) & flat['reference'].eq(reference)]
        for rows, count, answer in ((blank & record, kept, 'no-answer'),
                                    (blank & ~record, unseen, 'unobserved')):
            assert int(rows.sum()) == count, (t, var, answer)
            served = gate[gate['i'].isin(_served_ids(form.index[rows], t))]
            assert served['Response'].value_counts().to_dict() == (
                {answer: count} if count else {}), (t, var)


def _uganda_gates(t):
    flat = _delivered('Uganda').reset_index()
    return flat[flat['t'].eq(t) & flat['instrument'].eq('agriculture-module')]


@pytest.mark.requires_s3
def test_uganda_2009_10_the_cover_names_the_visit_of_six_gates():
    # no answer and no row for the visit, but the cover says that it took place
    gates = _uganda_gates('2009-10')
    cover = _raw('Uganda/2009-10/Data/GSEC1.dta').set_index('HHID')['visit']
    six = {'1021001107': 1, '4033000608': 1, '2073000505': 2, '2163000310': 2,
           '3203002107': 2, '415300070907': 2}
    assert cover[list(six)].to_dict() == six
    crops = gates[gates['activity'].eq('crops')]
    for hh, visit in six.items():
        own = crops[crops['i'].isin(_served_ids([hh], '2009-10'))].set_index('visit')['Response']
        assert own[visit] == 'no-answer', hh
        assert own[3 - visit] == ('no' if hh == '415300070907' else 'unobserved'), hh
    # "Interviewed in Oct-Dec 2010 in 1 Visit" names neither visit
    assert cover['205300090606'] == 3
    own = crops[crops['i'].isin(_served_ids(['205300090606'], '2009-10'))]
    assert own.set_index('visit')['Response'].to_dict() == {1: 'yes', 2: 'unobserved'}


@pytest.mark.requires_s3
def test_uganda_2009_10_a_parcel_number_is_no_record_of_a_visit():
    # {gate: blanks after a Yes with parcel-number rows alone: cover names the visit, does not}
    parcel = {'3A': 'a3aq1', '4A': 'a4aq2', '5A': 'a5aq1',
              '3B': 'a3bq1', '4B': 'a4bq2', '5B': 'a5bq1'}
    files = {n: _raw(f'Uganda/2009-10/Data/AGSEC{n}.dta') for n in parcel}
    lists = [set(d[['HHID', parcel[n]]].dropna().itertuples(index=False, name=None))
             for n, d in files.items()]
    assert len(lists[0]) == 5792 and all(x == lists[0] for x in lists)
    form = _raw('Uganda/2009-10/Data/AGSEC1.dta').set_index('HHID')
    cover = _raw('Uganda/2009-10/Data/GSEC1.dta').set_index('HHID').reindex(form.index)
    gates = _uganda_gates('2009-10')
    animals = ['a6aq1', 'a6bq1', 'a6cq1']
    for var, activity, visit, named, other in (
            ('a4aq1', 'crops', 1, 7, 17), ('a4bq1', 'crops', 2, 15, 43),
            ('a6aq1', 'cattle_and_pack_animals', 1, 1, 1), ('a6bq1', 'small_animals', 1, 1, 1),
            ('a6cq1', 'poultry', 1, 1, 1)):
        listed, answered = set(), set()
        for n in ('3A', '4A', '5A') if visit == 1 else ('3B', '4B', '5B'):
            rest = files[n].drop(columns=['HHID', parcel[n]])
            listed |= set(files[n]['HHID'])
            answered |= set(files[n]['HHID'][(rest.notna() & rest.astype(str).ne('')).any(axis=1)])
        alone = (form[var].isna() & form.index.isin(listed - answered)
                 & cover['h19q2' if var in animals else 'h19q1'].eq(1))
        if var in animals:
            alone &= form[['a4aq1', *animals]].isna().all(axis=1)
        for hit, count, answer in ((alone & cover['visit'].eq(visit), named, 'no-answer'),
                                   (alone & cover['visit'].ne(visit), other, 'unobserved')):
            assert int(hit.sum()) == count, (var, answer)
            own = gates[gates['activity'].eq(activity) & gates['visit'].eq(visit)
                        & gates['i'].isin(_served_ids(form.index[hit], '2009-10'))]
            assert own['Response'].value_counts().to_dict() == {answer: count}, var


@pytest.mark.requires_s3
def test_uganda_2009_10_animal_gates_blank_after_a_no_to_livestock():
    # the same rule; 1021001107 has no answer, and its cover names visit 1
    form = _raw('Uganda/2009-10/Data/AGSEC1.dta').set_index('HHID')
    cover = _raw('Uganda/2009-10/Data/GSEC1.dta').set_index('HHID').reindex(form.index)
    gates = _uganda_gates('2009-10')
    for var, activity, count in (('a6aq1', 'cattle_and_pack_animals', 3),
                                 ('a6bq1', 'small_animals', 3), ('a6cq1', 'poultry', 4)):
        blank = form.index[form[var].isna() & cover['h19q2'].eq(2)]
        assert len(blank) == count and '1021001107' in blank
        ids = _served_ids(blank, '2009-10')
        served = gates[gates['activity'].eq(activity) & gates['i'].isin(ids)]
        assert served['Response'].value_counts().to_dict() == {'no-answer': count}, var
    assert cover.loc['1021001107', 'visit'] == 1


# (gate, activity, blank gates of households sent to it: with a record of visit 1, without)
STATUS_WAVES = {
    '2010-11': ('AGSEC1', 'HHID', [('a4aq1', 'crops', 18, 28),
                                   ('a6aq1', 'cattle_and_pack_animals', 36, 25),
                                   ('a6bq1', 'small_animals', 51, 25),
                                   ('a6cq1', 'poultry', 35, 25)]),
    '2013-14': ('AGSEC6A_1', 'HHID', [('a6aq1', 'cattle_and_pack_animals', 1, 1)]),
}


@pytest.mark.requires_s3
@pytest.mark.parametrize('t', sorted(STATUS_WAVES))
def test_uganda_a_blank_gate_without_a_released_first_visit_is_unobserved(t):
    # a1bq6: 1 Completed, 2 Partially done, 3 Not done
    from lsms_library.countries.Uganda._.uganda import _format_agsec_hhid
    name, key, gates = STATUS_WAVES[t]

    def read(path):
        frame = _raw(f'Uganda/{t}/Data/{path}.dta')
        return frame.set_index(_format_agsec_hhid(frame[key], t))
    form, status = read(name), read('AGSEC1')['a1bq6']
    rows = set().union(*(read(f'AGSEC{n}A').index for n in '345'))
    asked = (read('GSEC19')['h19q2'].reindex(form.index).eq(1) if t == '2013-14'
             else pd.Series(True, form.index))
    seen = status.reindex(form.index).isin([1, 2]) | form.index.isin(rows)
    animals = [var for var, activity, *_ in gates if activity != 'crops']
    served = _uganda_gates(t)
    served = served[served['visit'].eq(1)]
    for var, activity, kept, unseen in gates:
        record = seen if activity == 'crops' else (
            seen | form.reindex(columns=['a4aq1', *animals]).notna().any(axis=1))
        blank = form[var].isna() & asked
        gate = served[served['activity'].eq(activity)]
        for hit, count, answer in ((blank & record, kept, 'no-answer'),
                                   (blank & ~record, unseen, 'unobserved')):
            assert int(hit.sum()) == count, (var, answer)
            own = gate[gate['i'].isin(_served_ids(form.index[hit], t))]
            assert own['Response'].value_counts().to_dict() == {answer: count}, var


@pytest.mark.requires_s3
def test_uganda_2015_16_the_cover_names_the_first_visit_of_the_household_left_blank():
    # H1710201: no answer, row or status on the form; "Response code - 1st visit" = 1
    cover = _raw('Uganda/2015-16/Data/gsec1.dta').set_index('HHID').loc['H1710201']
    form = _raw('Uganda/2015-16/Data/AGSEC1.dta').set_index('HHID').loc['H1710201']
    assert cover['h1bq6a'] == 1 and pd.isna(form['a1bq6'])
    assert form[['lvstck', 'hh_anm', 'hh_plty']].isna().all()
    gates = _uganda_gates('2015-16')
    own = gates[gates['i'].isin(_served_ids(['H1710201'], '2015-16'))]
    assert own['Response'].tolist() == ['no-answer'] * 3


@pytest.mark.requires_s3
def test_uganda_a_blank_gate_after_a_skip_nobody_followed_is_unobserved():
    # (blank, answered) after a No to the gate's own link question, on the form
    from lsms_library.countries.Uganda._.uganda import _format_agsec_hhid
    flat = _delivered('Uganda').reset_index()
    for t, name, key, link, asked, var, want, state in (
            ('2009-10', 'AGSEC1', 'HHID', 'GSEC1', 'h19q1', 'a4aq1', (38, 48), {'unobserved': 38}),
            ('2009-10', 'AGSEC1', 'HHID', 'GSEC1', 'h19q1', 'a4bq1', (58, 28), {'unobserved': 58}),
            ('2015-16', 'AGSEC1', 'HHID', 'gsec19', 'h19q2', 'lvstck', (3, 731), {'unobserved': 3}),
            # the form is administered whole after a Yes to crops: 8 of 9 said so
            ('2005-06', 'AGSEC10CC', 'HHID', 'GSEC18', 'h18q2', 'a10cq1', (9, 529),
             {'no-answer': 8, 'unobserved': 1})):
        form = _raw(f'Uganda/{t}/Data/{name}.dta')
        cover = _raw(f'Uganda/{t}/Data/{link}.dta')
        no = form[key].isin(cover.loc[cover[asked].eq(2), 'hhid' if t == '2015-16' else 'HHID'])
        blank = no & form[var].isna()
        assert (int(blank.sum()), int((no & ~blank).sum())) == want, (t, var)
        gate = flat[flat['t'].eq(t) & flat['Question'].eq(f'{name}.{var}')]
        ids = _served_ids(_format_agsec_hhid(form.loc[blank, key], t), t)
        got = gate[gate['i'].isin(ids)]
        assert got['Response'].value_counts().to_dict() == state, (t, var)


@pytest.mark.requires_s3
def test_uganda_2010_11_serves_no_second_visit_answer_without_a_second_visit():
    # ruling F1 on PR #2267: 34 No, 5 Yes and 49 blanks under "Not done"
    raw = _raw('Uganda/2010-11/Data/AGSEC1.dta')
    held = raw.loc[raw['a1bq7s'].eq(3), 'a4bq1']
    assert held.value_counts().to_dict() == {2: 34, 1: 5} and held.isna().sum() == 49
    flat = _delivered('Uganda').reset_index()
    gate = flat[flat['t'].eq('2010-11') & flat['reference'].eq('season_2')]
    assert set(gate['visit']) == {2}
    # 88 not visited, and the 31 blanks of the 127 with no visit-2 status
    assert gate['Response'].eq('unobserved').sum() == 88 + 31
    assert gate.loc[gate['Response'].eq('unobserved'), 'Code'].isna().all()


@pytest.mark.requires_s3
def test_uganda_a_no_to_one_question_is_not_a_no_to_another():
    wave = _delivered('Uganda').reset_index()
    wave = wave[wave['t'].eq('2018-19') & wave['instrument'].eq('agriculture-module')]
    by = wave[wave['visit'].eq(1)].pivot(index='i', columns='activity', values='Response')
    assert (by['cattle_and_pack_animals'].eq('no') & by['small_animals'].eq('yes')).any()
    assert (by['crops'].eq('no') & by['poultry'].eq('yes')).any()


@pytest.mark.requires_s3
def test_uganda_not_asked_names_the_answers_that_say_so():
    flat = _delivered('Uganda').reset_index()
    skipped = flat[flat['Response'].eq('not-asked')]
    assert skipped['Routing'].notna().all()
    # 2011-12 releases no link answer: nothing certifies a skip
    assert '2011-12' not in set(skipped['t'])
    # the households without an agriculture form need a No to both link questions
    assert set(skipped.loc[skipped['t'].eq('2013-14'), 'Routing']) == {
        'GSEC19.h19q1 = 2 & GSEC19.h19q2 = 2'}


NIGERIA_COVERS = {
    '2010Q3': ('2010-11/Data/Post Planting Wave 1/Household/secta_plantingw1.dta', 'saq22a', 2),
    '2012Q3': ('2012-13/Data/Post Planting Wave 2/Household/secta_plantingw2.dta', 'saq22a', 2),
    '2015Q3': ('2015-16/Data/secta_plantingw3.dta', 'saq22a', 2),
    '2023Q3': ('2023-24/Data/Post Planting Wave 5/Household/secta_plantingw5.dta',
               'interview_result', 3)}


@pytest.mark.requires_s3
def test_nigeria_serves_no_household_the_cover_did_not_interview():
    from lsms_library.local_tools import format_id
    flat = _delivered('Nigeria').reset_index()
    filled = {}
    for t, (path, result, last) in NIGERIA_COVERS.items():
        raw = _raw(f'Nigeria/{path}')
        out = raw[~raw[result].between(1, last)]
        assert not set(out['hhid'].map(format_id)) & set(flat.loc[flat['t'].eq(t), 'i']), t
        filled[t] = (len(out), int(out['ag1'].notna().sum()))
    # the covers hold an answer for many of them
    assert filled == {'2010Q3': (3, 1), '2012Q3': (113, 113), '2015Q3': (85, 71),
                      '2023Q3': (296, 8)}


@pytest.mark.requires_s3
def test_nigeria_land_not_cultivated_is_two_questions():
    # until 2015Q3 the forms ask about land OWNED, from 2018Q3 "own or use"
    flat = _delivered('Nigeria').reset_index()
    rounds = flat.groupby('activity')['t'].agg(set)
    assert rounds['land_not_cultivated'] == {'2010Q3', '2012Q3', '2015Q3', '2016Q1'}
    assert rounds['land_not_cultivated_own_or_use'] == {'2018Q3', '2023Q3'}


@pytest.mark.requires_s3
def test_nigeria_recalled_seasons_stay_in_the_round_that_asked():
    flat = _delivered('Nigeria').reset_index()
    recalled = flat[flat['Retrospective'].eq(True)]
    assert set(recalled['t']) == {'2023Q3'}
    assert recalled.groupby('reference')['Season'].unique().map(
        lambda s: [x for x in s if pd.notna(x)]).to_dict() == {
        'past_5_seasons': [], 'retro_1': ['2022/23'], 'retro_2': ['2021/22'],
        'retro_3': ['2020/21'], 'retro_4': ['2019/20'], 'retro_5': ['2018/19']}


@pytest.mark.requires_s3
def test_malawi_serves_the_livestock_gate_only_where_it_can_say_no():
    flat = _delivered('Malawi').reset_index()
    gate = flat[flat['activity'].eq('livestock') & flat['instrument'].eq('agriculture-module')]
    assert set(gate['t']) == {'2004-05', '2010-11', '2013-14'}
    later = gate[gate['t'].ne('2004-05') & gate['Response'].eq('not-asked')]
    assert later.groupby('t')['Routing'].nunique().max() <= 2
    # everyone the form does not hold said No to Module X's livestock item
    cover = flat[flat['activity'].eq('livestock') & flat['instrument'].eq('cover')]
    both = later.merge(cover, on=['t', 'i'], suffixes=('', '_cover'))
    assert len(both) == len(later) == 1870 + 781
    assert set(both['Response_cover']) == {'no'}
