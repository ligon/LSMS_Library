"""farm_participation (GH #2211): the shared builder, its registration, and the
delivered stage-1 cells.

Three tiers:

* synthetic -- ``lsms_library.farm_participation`` on hand-built screens:
  every ``Response`` state, the spine rule (ruling 2), the twice-released
  assertion (ruling 4), the id bridge (ruling 5), the disagreement count
  (ruling 6) and the attrs a frame carries;
* config -- the canonical registration in ``data_info.yml`` agrees with the
  module's vocabularies in both directions, the three countries declare the
  table on their route, the reviewed spine files name exactly the waves that
  build it, the read side moves no build fingerprint, and Mali's mapping.py
  hook refuses a row it cannot place before it reads anything;
* data-gated (``requires_s3``) -- the delivered counts of the design note
  (SkunkWorks/farm_participation.org), cold or warm.
"""
from __future__ import annotations

import json
from pathlib import Path

import numpy as np
import pandas as pd
import pytest
import yaml

from lsms_library import farm_participation as fp
from lsms_library.paths import countries_root

COUNTRIES = ('Malawi', 'Burkina_Faso', 'Mali')
# How each country builds its waves: a wave script under `materialize: make`,
# or (Mali, ruling Q10 (d) of 2026-12-22) a data_info.yml entry and a
# mapping.py hook, which leaves Mali's Makefile and its digest pins alone.
ROUTE = {'Malawi': 'make', 'Burkina_Faso': 'make', 'Mali': 'yaml'}
YES_NO = {'1': 'Yes', '2': 'No'}


def _screen(name, rows, labels=None):
    """``rows``: ``[(i, {var: code}), ...]``; repeated ``i`` is a roster."""
    frame = pd.DataFrame([r for _, r in rows], index=pd.Index([i for i, _ in rows], name='i'))
    return fp.Screen(name, frame, labels or {})


def _rows(df, key):
    return df.xs(key, level=['activity', 'reference', 'instrument', 'visit'])


# ---------------------------------------------------------------------------
# synthetic
# ---------------------------------------------------------------------------

class TestLabelsAndCodes:
    @pytest.mark.parametrize('label,expected', [
        ('Yes', 'yes'), ('YES', 'yes'), ('1. Oui', 'yes'), ('Sim', 'yes'),
        ('No', 'no'), ('Non', 'no'), ('2. Non', 'no'), ('Não', 'no'),
        ("Don't know", None), ('missing', None), (None, None), (np.nan, None),
    ])
    def test_label_class(self, label, expected):
        assert fp.label_class(label) == expected

    @pytest.mark.parametrize('value,expected', [
        (1.0, '1'), (2, '2'), ('1', '1'), (' 2.0 ', '2'), (1.5, '1.5'),
        (np.nan, None), (None, None), ('', None), (pd.NA, None),
    ])
    def test_code_str(self, value, expected):
        assert fp.code_str(value) == expected

    def test_a_blank_is_never_a_code_under_string_inference(self):
        # pandas 3 infers a mapped str/None mix as `str` with NaN blanks; the
        # first cold build counted that NaN as a code (TypeError on sort).
        s = pd.Series([1.0, np.nan, 2.0], index=['a', 'b', 'c'])
        assert fp._code_series(s).tolist() == ['1', None, '2']
        screen = _screen('S', [('a', {'x': 1.0}), ('b', {'x': np.nan}), ('b', {'x': 1.0})])
        assert fp._household_codes(screen, 'x') == {'a': ('1',), 'b': ('1',)}


class TestResponses:
    """One synthetic wave that produces all six states."""

    def _wave(self):
        s = _screen('S', [
            ('yes', {'q': 1, 'r': 2}),
            ('no', {'q': 2, 'r': 2}),
            ('skipped', {'q': np.nan, 'r': 1}),       # routed past q
            ('blank', {'q': np.nan, 'r': 2}),          # asked, blank
            ('dk', {'q': 9, 'r': 2}),                  # a code not labelled Yes/No
            ('twice', {'q': 1, 'r': 2}),
            ('twice', {'q': 2, 'r': 2}),               # a roster that disagrees
            ('outside', {'q': 1, 'r': 2}),             # not on the cover
            ('routeless', {'q': np.nan, 'r': np.nan}), # q blank, routing blank
        ], labels={'q': {**YES_NO, '9': "Don't know"}})
        other = _screen('Other', [('elsewhere', {'z': 1})])
        spine = ['yes', 'no', 'skipped', 'blank', 'dk', 'twice', 'routeless', 'elsewhere', 'absent']
        q = fp.Question('crops', 'rainy', 'cover',
                        (fp.Source('S', 'q', skip=fp.route(('r', [1])), ask=fp.route(('r', [2])),
                                   season='2023/24'),))
        return fp.build('2024-25', spine, {'S': s, 'Other': other}, [q])

    def test_every_state(self):
        df, counts = self._wave()
        got = _rows(df, ('crops', 'rainy', 'cover', 1)).reset_index('t', drop=True)
        expected = {
            'yes': ('yes', '1', None), 'no': ('no', '2', None),
            'skipped': ('not-asked', None, 'S.r = 1'), 'blank': ('no-answer', None, None),
            'dk': ('no-answer', '9', None), 'twice': ('conflict', '1|2', None),
            'outside': ('yes', '1', None), 'routeless': ('unobserved', None, None),
            'elsewhere': ('not-asked', None, 'Other'), 'absent': ('unobserved', None, None),
        }
        for hh, (response, code, routing) in expected.items():
            row = got.loc[hh]
            assert row['Response'] == response, hh
            assert (None if pd.isna(row['Code']) else row['Code']) == code, hh
            assert (None if pd.isna(row['Routing']) else row['Routing']) == routing, hh
        assert set(got['Response']) == set(fp.RESPONSES)
        assert counts == {'cover': 9, 'outside_cover': 1}

    def test_spine_rule(self):
        df, _ = self._wave()
        # every cover household has a row, and the outside one is served too
        assert set(df.index.get_level_values('i')) == {
            'yes', 'no', 'skipped', 'blank', 'dk', 'twice', 'routeless', 'elsewhere',
            'absent', 'outside'}

    def test_columns_and_dtypes(self):
        df, _ = self._wave()
        assert list(df.index.names) == fp.INDEX
        assert list(df.columns) == fp.COLUMNS
        assert df.index.is_unique
        assert df['Question'].eq('S.q').all()
        answered = df[df['Response'].isin(['yes', 'no', 'no-answer'])]
        assert answered['Season'].eq('2023/24').all()
        assert not df['Retrospective'].any()

    def test_an_answer_is_served_whatever_the_routing(self):
        s = _screen('S', [('h', {'q': 1, 'r': 1})], labels={'q': YES_NO})
        q = fp.Question('crops', 'rainy', 'cover', (fp.Source('S', 'q', skip=fp.route(('r', [1]))),))
        df, _ = fp.build('t', ['h'], {'S': s}, [q])
        assert df['Response'].tolist() == ['yes']

    def test_two_sources_one_household_conflict(self):
        # 2010-11's Full_Sample shape: one file, two blocks, one answer each.
        s = _screen('S', [('h', {'a': 1, 'b': 2}), ('k', {'a': 1, 'b': np.nan})],
                    labels={'a': YES_NO, 'b': YES_NO})
        q = fp.Question('livestock', '12_months', 'cover', (fp.Source('S', 'a'), fp.Source('S', 'b')))
        df, _ = fp.build('t', ['h', 'k'], {'S': s}, [q])
        got = df.reset_index().set_index('i')
        assert got.loc['h', 'Response'] == 'conflict' and got.loc['h', 'Question'] == 'S.a|S.b'
        assert got.loc['k', 'Response'] == 'yes' and got.loc['k', 'Question'] == 'S.a'

    def test_ask_unsettled_is_unobserved(self):
        s = _screen('S', [('h', {'q': np.nan, 'r': 3})], labels={'q': YES_NO})
        q = fp.Question('crops', 'rainy', 'cover',
                        (fp.Source('S', 'q', skip=fp.route(('r', [1])), ask=fp.route(('r', [2]))),))
        df, _ = fp.build('t', ['h'], {'S': s}, [q])
        assert df['Response'].tolist() == ['unobserved']

    def test_blank_unobserved_without_routing(self):
        s = _screen('S', [('h', {'q': np.nan})])
        q = fp.Question('crops', 'rainy', 'cover', (fp.Source('S', 'q', blank='unobserved'),))
        df, _ = fp.build('t', ['h'], {'S': s}, [q])
        assert df['Response'].tolist() == ['unobserved']

    def test_season_from_a_variable(self):
        s = _screen('S', [('h', {'q': 1, 'when': 3})],
                    labels={'q': YES_NO, 'when': {'3': '2018/2019'}})
        q = fp.Question('crops_or_land', 'rainy', 'cover', (fp.Source('S', 'q', season_var='when'),))
        df, _ = fp.build('t', ['h'], {'S': s}, [q])
        assert df['Season'].tolist() == ['2018/2019']

    def test_refusals(self):
        s = _screen('S', [('h', {'q': 1})])
        q = fp.Question('crops', 'rainy', 'cover', (fp.Source('S', 'q'),))
        with pytest.raises(ValueError, match='share the index'):
            fp.build('t', ['h'], {'S': s}, [q, q])
        with pytest.raises(ValueError, match='lacks'):
            fp.build('t', ['h'], {'S': s},
                     [fp.Question('crops', 'rainy', 'cover', (fp.Source('S', 'nope'),))])
        with pytest.raises(ValueError, match='no screen'):
            fp.build('t', ['h'], {'S': s},
                     [fp.Question('crops', 'rainy', 'cover', (fp.Source('T', 'q'),))])
        with pytest.raises(ValueError, match='blank or repeated'):
            fp.build('t', ['h', 'h'], {'S': s}, [q])
        with pytest.raises(ValueError, match='unknown activity'):
            fp.Question('farming', 'rainy', 'cover', (fp.Source('S', 'q'),))
        with pytest.raises(ValueError, match='unknown reference'):
            fp.Question('crops', 'monsoon', 'cover', (fp.Source('S', 'q'),))

    def test_read_screen_refuses_a_blank_id(self):
        raw = pd.DataFrame({'q': [1, 2]})
        with pytest.raises(ValueError, match='no household id'):
            fp.read_screen('S', 'unused.dta', ids=pd.Series(['a', None]), columns=['q'], frame=raw)


class TestCopiesAndBridge:
    def test_twice_released_equal(self):
        a = _screen('A', [('h', {'x': 1}), ('k', {'x': np.nan})])
        b = _screen('B', [('h', {'y': 1.0}), ('k', {'y': np.nan})])
        assert fp.assert_copies_equal(a, b, [('x', 'y')]) == 2

    def test_twice_released_differ(self):
        a = _screen('A', [('h', {'x': 1}), ('k', {'x': np.nan})])
        b = _screen('B', [('h', {'y': 2}), ('k', {'y': np.nan})])
        with pytest.raises(ValueError, match='differ on 1 of 2'):
            fp.assert_copies_equal(a, b, [('x', 'y')])

    def test_twice_released_blank_against_answer(self):
        a = _screen('A', [('h', {'x': np.nan})])
        b = _screen('B', [('h', {'y': 2})])
        with pytest.raises(ValueError, match='differ'):
            fp.assert_copies_equal(a, b, [('x', 'y')])

    def test_twice_released_missing_household(self):
        a = _screen('A', [('h', {'x': 1})])
        b = _screen('B', [('h', {'y': 1})])
        with pytest.raises(ValueError, match='missing'):
            fp.assert_copies_equal(a, b, [('x', 'y')], households=['h', 'k'])

    def _bridge(self):
        return {'H1': '101', 'H2': '102', 'H3': '103'}

    def test_bridge_fills_blank_ids(self):
        carried = pd.Series(['101', None, None])
        key = pd.Series(['H1', 'H2', 'H3'])
        assert fp.bridge_ids(carried, key, self._bridge()).tolist() == ['101', '102', '103']

    def test_bridge_refuses_disagreement(self):
        with pytest.raises(ValueError, match='disagrees'):
            fp.bridge_ids(pd.Series(['999', None]), pd.Series(['H1', 'H2']), self._bridge())

    def test_bridge_refuses_unreached_row(self):
        with pytest.raises(ValueError, match='reaches no id for 1'):
            fp.bridge_ids(pd.Series([None, None]), pd.Series(['H1', 'H9']), self._bridge())
        with pytest.raises(ValueError, match='reaches no id'):
            fp.bridge_ids(pd.Series([None]), pd.Series([np.nan]), self._bridge())

    def test_bridge_refuses_a_shared_id(self):
        with pytest.raises(ValueError, match='another row has'):
            fp.bridge_ids(pd.Series([None, None]), pd.Series(['H1', 'H1']), self._bridge())


class TestSpineAndAttrs:
    def test_check_spine(self):
        recorded = {'t': {'cover': 2, 'outside_cover': 0, 'not_interviewed': 1}}
        fp.check_spine('t', {'cover': 2, 'outside_cover': 0}, 1, recorded)
        with pytest.raises(ValueError, match='differ from the reviewed'):
            fp.check_spine('t', {'cover': 3, 'outside_cover': 0}, 1, recorded)
        with pytest.raises(ValueError, match='differ from the reviewed'):
            fp.check_spine('u', {'cover': 2, 'outside_cover': 0}, 1, recorded)

    def test_load_spine_skips_comments(self, tmp_path):
        (tmp_path / '_').mkdir()
        (tmp_path / '_' / fp.SPINE_FILE).write_text(json.dumps(
            {'_comment': 'x', 't': {'cover': 1, 'outside_cover': 0, 'not_interviewed': 0}}))
        assert fp.load_spine(tmp_path) == {'t': {'cover': 1, 'outside_cover': 0, 'not_interviewed': 0}}

    def _frame(self):
        s = _screen('S', [('h', {'a': 1, 'b': 2, 'c': 1}), ('k', {'a': 1, 'b': 1, 'c': 2}),
                          ('m', {'a': 2, 'b': np.nan, 'c': 1})],
                    labels={'a': YES_NO, 'b': YES_NO, 'c': YES_NO})
        qs = [fp.Question('fishing_or_fish_trading', '12_months', 'cover', (fp.Source('S', 'a'),)),
              fp.Question('fishing_or_fish_trading', '12_months', 'cover', (fp.Source('S', 'b'),), visit=2),
              fp.Question('fishing_or_fish_trading', 'past_5_seasons', 'cover', (fp.Source('S', 'c'),),
                          visit=2, retrospective=True)]
        df, _ = fp.build('2016-17', ['h', 'k', 'm'], {'S': s}, qs)
        return df

    def test_disagreements_same_period_only(self):
        got = fp.disagreements(self._frame())
        # h: a Yes, b No -> counted; k agrees; m: b blank.  'c' is another period.
        assert got == {'2016-17': {'fishing_or_fish_trading/12_months': {'cover@1|cover@2': 1}}}

    def test_attrs_serialize(self, tmp_path):
        df = self._frame()
        (tmp_path / '_').mkdir()
        (tmp_path / '_' / fp.SPINE_FILE).write_text(json.dumps(
            {'2016-17': {'cover': 3, 'outside_cover': 0, 'not_interviewed': 0}}))
        fp._load_spine.cache_clear()
        fp.attach_attrs(df, 'Testland', tmp_path)
        rec = df.attrs[fp.ATTRS_KEY]['Testland']['2016-17']
        assert rec['households'] == 3 and rec['cover'] == 3
        assert rec['responses']['fishing_or_fish_trading/12_months/cover/1'] == {'no': 1, 'yes': 2}
        assert rec['disagreements'] == {'fishing_or_fish_trading/12_months': {'cover@1|cover@2': 1}}
        json.dumps(df.attrs)
        path = tmp_path / 'x.parquet'
        df.to_parquet(path)
        assert pd.read_parquet(path).attrs[fp.ATTRS_KEY] == df.attrs[fp.ATTRS_KEY]

    def test_merge_attrs_is_a_union(self):
        a = {fp.ATTRS_KEY: {'A': {'t': {}}}}
        b = {fp.ATTRS_KEY: {'B': {'t': {}}}}
        assert set(fp.merge_attrs([a, b, {}])) == {'A', 'B'}


# ---------------------------------------------------------------------------
# config
# ---------------------------------------------------------------------------

def _data_info():
    return yaml.safe_load((Path(fp.__file__).parent / 'data_info.yml').read_text())


def _wave_info(path):
    loader = type('L', (yaml.SafeLoader,), {})
    loader.add_multi_constructor('!', lambda l, s, n: None)
    return yaml.load(Path(path).read_text(), Loader=loader)


def _scheme(country):
    text = (countries_root() / country / '_' / 'data_scheme.yml').read_text()
    # data_scheme.yml may carry !make tags; the farm_participation block does not.
    loader = type('L', (yaml.SafeLoader,), {})
    loader.add_multi_constructor('!', lambda l, s, n: None)
    return yaml.load(text, Loader=loader)


class TestRegistration:
    def test_canonical_vocabularies_match_the_module(self):
        cols = _data_info()['Columns']['farm_participation']
        assert set(cols['Response']['spellings']) == set(fp.RESPONSES)
        assert set(cols['activity']['spellings']) == set(fp.ACTIVITIES)
        assert set(cols['reference']['spellings']) == set(fp.REFERENCES)
        assert set(cols['instrument']['spellings']) == set(fp.INSTRUMENTS)
        assert {c for c, spec in cols.items() if spec.get('required')} == {
            'Response', 'Question', 'Retrospective'}

    def test_canonical_index(self):
        info = _data_info()['Index Info']['index_info']['farm_participation']
        assert info.replace(' ', '') == '(t,v,i,activity,reference,instrument,visit)'

    @pytest.mark.parametrize('country', COUNTRIES)
    def test_country_declares_the_table(self, country):
        entry = _scheme(country)['Data Scheme']['farm_participation']
        assert entry['index'].replace(' ', '') == '(t,i,activity,reference,instrument,visit)'
        assert entry.get('materialize') == ('make' if ROUTE[country] == 'make' else None)
        assert set(c for c in entry if c not in ('index', 'materialize')) == set(fp.COLUMNS)

    @pytest.mark.parametrize('country', COUNTRIES)
    def test_spine_names_exactly_the_waves_that_build(self, country):
        root = countries_root() / country
        scripts = {p.parent.parent.name for p in root.glob('*/_/farm_participation.py')}
        entries = {p.parent.parent.name for p in root.glob('*/_/data_info.yml')
                   if 'farm_participation' in (_wave_info(p) or {})}
        # one route per country, never both
        if ROUTE[country] == 'make':
            assert entries == set()
        else:
            assert scripts == set()
        spine = fp._load_spine.__wrapped__(str(root / '_' / fp.SPINE_FILE))
        assert set(spine) == scripts | entries
        for counts in spine.values():
            assert set(counts) == {'cover', 'outside_cover', 'not_interviewed'}

    def test_read_side_moves_no_fingerprint(self):
        from lsms_library import _build_registry
        for name in ('attach_attrs', 'merge_attrs', 'disagreements', 'load_spine', '_load_spine'):
            assert f'lsms_library.farm_participation.{name}' in _build_registry._EXCLUDED_CALLABLES

    def test_feature_carries_the_attrs(self):
        from lsms_library import feature
        assert any(c.name == 'farm_participation' for c in feature._ATTRS_CARRIERS)


MALI_2021 = countries_root() / 'Mali' / '2021-22' / '_'


@pytest.fixture(scope='module')
def mali_hook():
    import importlib.util
    spec = importlib.util.spec_from_file_location(
        '_mali2211_mapping', MALI_2021 / 'mapping.py')
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def _mali_rows(cover=((1, 1, 1),), screen=((1, 1, 1),)):
    """The frame grab_data hands the hook: ``(t, i)`` rows of both files."""
    rows = [{'t': '2021-22', 'i': f'EHCVM21_{g}00{m}', '_fp_file': 'cover',
             's00q08': q, 's16aq00': np.nan} for g, m, q in cover]
    rows += [{'t': '2021-22', 'i': f'EHCVM21_{g}00{m}', '_fp_file': 'screen',
              's00q08': np.nan, 's16aq00': a} for g, m, a in screen]
    return pd.DataFrame(rows).set_index(['t', 'i'])


class TestMaliYamlRoute:
    """Ruling Q10 (d): Mali 2021-22 on the YAML path (no data is read here)."""

    def test_the_entry_stacks_the_two_files_and_marks_each(self):
        entry = _wave_info(MALI_2021 / 'data_info.yml')['farm_participation']
        assert entry['converted_categoricals'] is False
        assert 'dfs' not in entry
        cover, screen = entry['file']
        assert cover == 's00_me_mli2021.dta'
        assert list(screen) == ['s16a_me_mli2021.dta']
        assert screen['s16a_me_mli2021.dta']['_fp_file'][-1] == {'mappings': '_fp_screen_row'}
        assert entry['myvars']['_fp_file'][-1] == {'mappings': '_fp_cover_row'}
        assert entry['idxvars'] == {'i': ['grappe', 'menage']}
        assert {k: v for k, v in entry['myvars'].items() if k != '_fp_file'} == {
            's00q08': 's00q08', 's16aq00': 's16aq00'}

    def test_markers_and_id(self, mali_hook):
        row = pd.Series([12, 3])
        assert mali_hook._fp_cover_row(row) == 'cover'
        assert mali_hook._fp_screen_row(row) == 'screen'
        # the raw EHCVM21_ id every 2021-22 table uses (GH #1494)
        assert mali_hook.i(row) == 'EHCVM21_12003'

    def test_the_builder_names_no_formatting_function(self, mali_hook):
        import lsms_library.local_tools as tools
        names = set(tools.get_formatting_functions(MALI_2021 / 'mapping.py', '_mali2211_ff'))
        assert {'build', 'Question', 'Source', 'read_screen', 'check_spine'}.isdisjoint(names)

    @pytest.mark.parametrize('frame,match', [
        (lambda: _mali_rows().assign(_fp_file=['cover', 'other']), 'no known file'),
        (lambda: _mali_rows(screen=()), 'no screen rows'),
        (lambda: _mali_rows(cover=()), 'no cover rows'),
        (lambda: _mali_rows().assign(s00q08=[1, 1]), 's00q08 on a screen row'),
        (lambda: _mali_rows(cover=((1, 1, np.nan),)), 's00q08 blank'),
        (lambda: _mali_rows(screen=((1, 1, np.nan),)), 's16aq00 blank on every'),
        (lambda: _mali_rows().assign(s16aq00=[1, 1]), 's16aq00 on a cover row'),
        (lambda: _mali_rows().rename(index={'2021-22': '2018-19'}, level='t'), 'another wave'),
    ])
    def test_the_hook_refuses_a_row_it_cannot_place(self, mali_hook, frame, match):
        with pytest.raises(ValueError, match=match):
            mali_hook.farm_participation(frame())


# ---------------------------------------------------------------------------
# data-gated: the design note's counts
# ---------------------------------------------------------------------------

# (t, activity, reference, instrument, visit) -> {Response: rows}, from the
# design note's section 1 tables (SkunkWorks/farm_participation.org); the cold
# build of 2026-12-21 reproduces every one (ledger sweep-agw-participation).
EXPECTED = {
    'Malawi': {
        # X03 7,487 / 1,537 + Full_Sample X10 2,611 / 636
        ('2010-11', 'crops_or_land', 'rainy', 'cover', 1): {'yes': 10098, 'no': 2173},
        # X16 blank on Panel B, X22 blank on Panel A
        ('2013-14', 'fishing_or_fish_trading', '12_months', 'cover', 1): {
            'yes': 32, 'no': 2001, 'not-asked': 1967},
        ('2013-14', 'fishing_or_fish_trading', '12_months', 'cover', 2): {
            'yes': 26, 'no': 1941, 'not-asked': 2033},
        # X16 answered by 1,198 of 1,204 Panel B households; the 6 blank are
        # unobserved (ruling Q1 (b)), not routed past it
        ('2016-17', 'fishing_or_fish_trading', '12_months', 'cover', 1): {
            'yes': 415 + 76, 'no': 12032 + 2426, 'unobserved': 6, 'not-asked': 0,
            'no-answer': 0},
        ('2019-20', 'crops', 'dimba', 'cover', 2): {'yes': 345, 'no': 2811, 'no-answer': 22},
        ('2024-25', 'crops_or_land', 'past_5_seasons', 'cover', 1): {'yes': 307, 'no': 2603},
        ('2024-25', 'crops_or_land', 'past_5_seasons', 'cover', 2): {'yes': 95, 'no': 557},
    },
    # the explicit No of the e92cd6f77 table
    'Burkina_Faso': {('2021-22', 'crops', 'campaign', 'plot-roster', 1): {'no': 2817 + 1117}},
    'Mali': {('2021-22', 'crops', 'campaign', 'plot-roster', 1): {'yes': 2857, 'no': 3286}},
}
EXPECTED_DISAGREEMENTS = {
    ('Malawi', '2016-17', 'fishing_or_fish_trading/12_months', 'cover@1|cover@2'): 66,
}


@pytest.mark.requires_s3
@pytest.mark.parametrize('country', COUNTRIES)
def test_delivered(country):
    import lsms_library as ll
    try:
        df = ll.Country(country).farm_participation()
    except Exception as e:                       # pragma: no cover - no microdata
        pytest.skip(f'{country} farm_participation not buildable here: {e}')
    rec = df.attrs[fp.ATTRS_KEY][country]
    flat = df.reset_index()
    assert flat['v'].notna().all()
    assert set(flat['Response']) <= set(fp.RESPONSES)
    for t, r in rec.items():
        assert r['households'] == r['cover'] + r['outside_cover']
    for key, want in EXPECTED.get(country, {}).items():
        t, activity, reference, instrument, visit = key
        got = rec[t]['responses'][f'{activity}/{reference}/{instrument}/{visit}']
        for response, n in want.items():
            assert got.get(response, 0) == n, (key, response, got)
    for (c, t, cell, pair), n in EXPECTED_DISAGREEMENTS.items():
        if c == country:
            assert rec[t]['disagreements'][cell][pair] == n
    if country == 'Malawi':
        # X19b follows a No to X10 by design: not a disagreement (ruling 6)
        assert rec['2024-25']['disagreements'] == {}
