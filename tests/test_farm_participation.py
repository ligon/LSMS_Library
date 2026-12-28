"""farm_participation (GH #2211): the shared builder, its registration, and the
delivered questions.

Three tiers:

* synthetic -- ``lsms_library.farm_participation`` on hand-built screens:
  every ``Response`` state, the spine rule (ruling 2), the twice-released
  assertion (ruling 4), the id bridge (ruling 5), the disagreement count
  (ruling 6) and the attrs a frame carries;
* config -- the canonical registration in ``data_info.yml`` agrees with the
  module's vocabularies in both directions, the countries declare the
  table on their route, the reviewed spine files name exactly the waves that
  build it, the read side moves no build fingerprint, and the mapping.py
  hooks of Mali and Ethiopia refuse a row they cannot place;
* data-gated (``requires_s3``) -- every count the delivered attrs record, matched
  exactly, and Malawi's visit-2 rows for households with no visit 2 (ruling F1
  on PR #2267), cold or warm.  Only absent microdata skips.
"""
from __future__ import annotations

import json
import warnings
from pathlib import Path

import numpy as np
import pandas as pd
import pytest
import yaml

from lsms_library import farm_participation as fp
from lsms_library.paths import countries_root
from tests.served_data import held

COUNTRIES = ('Malawi', 'Burkina_Faso', 'Mali', 'Tanzania', 'Ethiopia', 'Niger',
             'Senegal', 'Benin', 'Togo', 'CotedIvoire', 'Guinea-Bissau')
# How each country builds its waves: a wave script under `materialize: make`,
# or (Mali, ruling Q10 (d) of 2026-12-22; Ethiopia, GH #2347) a data_info.yml
# entry and a mapping.py hook, which leaves the Makefile and its digest pins alone.
ROUTE = {'Malawi': 'make', 'Burkina_Faso': 'make', 'Mali': 'yaml', 'Tanzania': 'make',
         'Ethiopia': 'yaml', 'Niger': 'yaml', 'Senegal': 'make', 'Benin': 'yaml',
         'Togo': 'yaml', 'CotedIvoire': 'yaml', 'Guinea-Bissau': 'yaml'}
# One folder that builds several waves (Tanzania's wave_folder_map).
FOLDER_WAVES = {('Tanzania', '2008-15'): {'2008-09', '2010-11', '2012-13', '2014-15'}}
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
        assert df['Retrospective'].notna().all() and not df['Retrospective'].any()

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

    def test_ask_needs_every_listed_variable(self):
        # X09b / X19b: asked only after a No to BOTH X03 and X05 (review F4, R1)
        s = _screen('S', [('both', {'q': np.nan, 'a': 2, 'b': 2}),
                          ('one', {'q': np.nan, 'a': 2, 'b': 1})], labels={'q': YES_NO})
        q = fp.Question('crops_or_land', 'past_5_seasons', 'cover',
                        (fp.Source('S', 'q', ask=fp.route(('a', [2]), ('b', [2]))),),
                        retrospective=True)
        df, _ = fp.build('t', ['both', 'one'], {'S': s}, [q])
        got = df.reset_index().set_index('i')['Response']
        assert got['both'] == 'no-answer'
        assert got['one'] == 'unobserved'

    def test_not_asked_only_when_every_source_routes_past(self):
        # two sources hold the household, both blank: one routes it past, the
        # other cannot say (review F4, R3)
        s = _screen('S', [('mixed', {'a': np.nan, 'b': np.nan, 'r': 1, 'k': 3}),
                          ('past', {'a': np.nan, 'b': np.nan, 'r': 1, 'k': 1})],
                    labels={'a': YES_NO, 'b': YES_NO})
        q = fp.Question('livestock', '12_months', 'cover',
                        (fp.Source('S', 'a', skip=fp.route(('r', [1]))),
                         fp.Source('S', 'b', skip=fp.route(('k', [1])), ask=fp.route(('k', [2])))))
        df, _ = fp.build('t', ['mixed', 'past'], {'S': s}, [q])
        got = df.reset_index().set_index('i')
        assert got.loc['mixed', 'Response'] == 'unobserved'
        assert pd.isna(got.loc['mixed', 'Routing'])
        assert got.loc['past', 'Response'] == 'not-asked'
        assert got.loc['past', 'Routing'] == 'S.r = 1'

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

    def test_two_seasons_give_no_season(self):
        # a household whose rows name two periods has none (review F4, R4)
        s = _screen('S', [('h', {'q': 1, 'when': 3}), ('h', {'q': 1, 'when': 4})],
                    labels={'q': YES_NO, 'when': {'3': '2018/2019', '4': '2019/2020'}})
        q = fp.Question('crops_or_land', 'rainy', 'cover', (fp.Source('S', 'q', season_var='when'),))
        df, _ = fp.build('t', ['h'], {'S': s}, [q])
        assert df['Response'].tolist() == ['yes']
        assert df['Season'].isna().all()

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


class TestNotServed:
    """A wave whose form asks and whose release holds no answer (Tanzania
    2019-20): the caller who names it is told why, never handed a bare 0 rows."""

    WHY = {'2019-20': 'the release holds no answer'}

    def _country(self, tmp_path):
        (tmp_path / '_').mkdir()
        (tmp_path / '_' / fp.SPINE_FILE).write_text(json.dumps(
            {'_not_served': self.WHY, '2020-21': {'cover': 1, 'outside_cover': 0, 'not_interviewed': 0}}))
        return tmp_path

    def test_a_named_wave_warns_and_is_recorded(self, tmp_path):
        df = pd.DataFrame()
        with pytest.warns(fp.WaveNotServedWarning, match='2019-20: the release holds no answer'):
            fp.report_not_served(df, 'Testland', self._country(tmp_path), ['2019-20'])
        assert df.attrs[fp.ATTRS_KEY] == {'Testland': {'2019-20': {
            'households': 0, 'responses': {}, 'disagreements': {},
            'not_served': self.WHY['2019-20']}}}

    def test_an_all_waves_call_records_without_warning(self, tmp_path):
        df = pd.DataFrame()
        df.attrs[fp.ATTRS_KEY] = {'Testland': {'2020-21': {'households': 1}}}
        with warnings.catch_warnings():
            warnings.simplefilter('error')
            fp.report_not_served(df, 'Testland', self._country(tmp_path), None)
        assert set(df.attrs[fp.ATTRS_KEY]['Testland']) == {'2019-20', '2020-21'}
        assert df.attrs[fp.ATTRS_KEY]['Testland']['2020-21'] == {'households': 1}

    def test_another_wave_is_not_told(self, tmp_path):
        df = pd.DataFrame()
        with warnings.catch_warnings():
            warnings.simplefilter('error')
            fp.report_not_served(df, 'Testland', self._country(tmp_path), ['2020-21'])
        assert fp.ATTRS_KEY not in df.attrs

    def test_the_reason_is_no_spine_entry(self, tmp_path):
        assert set(fp.load_spine(self._country(tmp_path))) == {'2020-21'}


class TestTanzaniaHelpers:
    @pytest.fixture(scope='class')
    def tz(self):
        from lsms_library.countries.Tanzania._ import tanzania_participation
        return tanzania_participation

    def test_two_samples_and_no_form(self, tz):
        screens = {
            'U2': _screen('U2', [('refresh', {'q': 2})], labels={'q': YES_NO}),
            'EXT': _screen('EXT', [('ext', {'q': 1})], labels={'q': YES_NO}),
            'AG': _screen('AG', [('outside', {'g': 1})], labels={'g': YES_NO}),
        }
        qs = tz.u2_questions('U2', {'cultivate': 'q'}, other_samples=('EXT',))
        df, counts = fp.build('t', ['ext', 'refresh'], screens, qs)
        assert counts == {'cover': 2, 'outside_cover': 1}
        got = df.reset_index().set_index('i')
        assert got['Response'].to_dict() == {'refresh': 'no', 'ext': 'yes', 'outside': 'unobserved'}
        assert got.loc['refresh', 'Question'] == 'U2.q'
        assert got.loc['ext', 'Question'] == 'EXT.q'
        assert got['Routing'].isna().all()

    def test_complete_household_page_required(self, tz):
        def check(rows, labels=YES_NO):
            screen = _screen('U2', rows, labels={'q': labels})
            tz.check_household_screen(screen, ['h'], ['q'])
        good = [('h', {'q': 2})]
        check(good)
        for bad in (good * 2, [('other', {'q': 2})]):
            with pytest.raises(ValueError, match='household list'):
                check(bad)
        for code in (None, 3):
            with pytest.raises(ValueError, match='codes and labels'):
                check([('h', {'q': code})])
        with pytest.raises(ValueError, match='codes and labels'):
            check(good, {'1': 'No', '2': 'Yes'})

    def test_round_3_corrections_require_both_old_keys_and_no_collision(self, tz):
        old = list(tz.Y3_HHID_CORRECTIONS)
        new = list(tz.Y3_HHID_CORRECTIONS.values())
        for keys in (old[:1], new, old + new[:1], old + old[:1]):
            with pytest.raises(ValueError, match='round-3 corrections'):
                tz.round_3_ids(pd.DataFrame({'y3_hhid': keys}), 'test')

    def test_household_sources_are_cache_inputs(self):
        from lsms_library.local_tools import scan_script_data_refs, source_fingerprint
        folder = countries_root() / 'Tanzania' / '2008-15'
        refs = set(scan_script_data_refs(folder / '_' / 'farm_participation.py'))
        for file in ('NPS-R2/HH_SEC_V2.dta', 'NPS-R3/HH_SEC_U2.dta', 'NPS-R4/hh_sec_u2.dta'):
            assert '../Data/' + file in refs
            assert source_fingerprint(folder / 'Data' / file).startswith('dvc:')

    def test_form_codes_only_where_the_file_has_no_labels(self, tz):
        bare = tz.with_form_codes(_screen('S', [('h', {'q': 1})], labels={'q': {}}))
        assert bare.labels == {'q': {'1': 'YES', '2': 'NO'}}
        with pytest.raises(ValueError, match='now has value labels'):
            tz.with_form_codes(_screen('S', [('h', {'q': 1})], labels={'q': YES_NO}))

    def test_filter_page_mapping(self, tz):
        qs = tz.u2_questions('S', {k: k for k in (
            'cultivate', 'not_cultivated', 'long_rains', 'short_rains', 'livestock',
            'fishing', 'fish_trading')})
        assert {q.sources[0].var: (q.activity, q.reference) for q in qs} == {
            'cultivate': ('crops', 'current'), 'not_cultivated': ('land_not_cultivated', 'current'),
            'long_rains': ('crops_or_land', 'long_rainy'),
            'short_rains': ('crops_or_land', 'short_rainy'),
            'livestock': ('livestock', '12_months'), 'fishing': ('fishing', '12_months'),
            'fish_trading': ('fish_trading', '12_months')}
        assert {q.instrument for q in qs} == {'cover'}
        with pytest.raises(ValueError, match='unknown filter-page'):
            tz.u2_questions('S', {'farming': 'x'})

    def test_the_additional_plots_question_is_not_read(self):
        # ag2a_12's No means "no further plots", never "no short-rains crops"
        import ast
        root = countries_root() / 'Tanzania'
        for path in (*root.glob('*/_/farm_participation.py'), root / '_' / 'tanzania_participation.py'):
            tree = ast.parse(path.read_text())
            strings = {n.value for n in ast.walk(tree)
                       if isinstance(n, ast.Constant) and isinstance(n.value, str)}
            assert not strings & {'ag2a_12', 'ag2b_22', 'hh_b1b14', 'lf12_01', 'lf13_01'}, path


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
        folders = {p.parent.parent.name for p in root.glob('*/_/farm_participation.py')}
        scripts = set().union(*(FOLDER_WAVES.get((country, f), {f}) for f in folders))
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
        # a wave with a reason for having no rows is not a wave that builds
        assert not set(fp.load_not_served(root)) & set(spine)

    def test_read_side_moves_no_fingerprint(self):
        from lsms_library import _build_registry
        for name in ('attach_attrs', 'merge_attrs', 'disagreements', 'load_spine', '_load_spine',
                     'report_not_served', 'load_not_served'):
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

    def test_a_household_not_interviewed_has_no_row(self, mali_hook, monkeypatch):
        # s00q08 = 3 ("Non rempli") is off the spine and counted as not
        # interviewed (review F4, R6).  It has no s16a row: one would put it
        # back as outside_cover.  Labels and the reviewed spine are stubbed, so
        # no data is read; check_spine itself runs.
        monkeypatch.setattr(fp, 'read_labels', lambda path: {'s16aq00': {'1': 'Oui', '2': 'Non'}})
        monkeypatch.setattr(fp, 'load_spine', lambda country_dir: {
            '2021-22': {'cover': 2, 'outside_cover': 0, 'not_interviewed': 1}})
        out = mali_hook.farm_participation(
            _mali_rows(cover=((1, 1, 1), (1, 2, 2), (1, 3, 3)), screen=((1, 1, 1), (1, 2, 2))))
        assert set(out.index.get_level_values('i')) == {'EHCVM21_1001', 'EHCVM21_1002'}
        assert sorted(out['Response']) == ['no', 'yes']


class TestEhcvmScreens:
    """Mali's 2018-19 release has all three questions and a short 17.00 card."""

    @pytest.fixture
    def rows(self, monkeypatch):
        labels = {
            's16Aq00': {'0': 'Non', '1': 'Oui'},
            's17q00': {'1': 'Poss', '2': 'Ne poss', '-999999999': 'missing'},
            's18q01': {'1': 'Oui', '2': 'Non', '-999999999': 'missing'},
        }
        monkeypatch.setattr(fp, 'read_labels', lambda path: labels)
        monkeypatch.setattr(fp, '_load_spine', lambda path: {
            '2018-19': {'cover': 3, 'outside_cover': 0, 'not_interviewed': 0}})
        rows = [
            ('a', 1, 's00', 's00q08', 1), ('b', 2, 's00', 's00q08', 2),
            ('c', 1, 's00', 's00q08', 1),
            ('a', 1, 's16a', 's16Aq00', 0), ('b', 2, 's16a', 's16Aq00', 1),
            ('b', 2, 's16a', 's16Aq00', 1),
            ('a', 1, 's17', 's17q00', 1), ('b', 2, 's17', 's17q00', np.nan),
            ('c', 1, 's17', 's17q00', 1),
            ('b', 2, 's18_1', 's18q01', 2), ('c', 1, 's18_1', 's18q01', np.nan),
        ]
        return pd.DataFrame([{'t': '2018-19', 'i': i, 'vague': group, '_fp_file': name, var: value}
                             for i, group, name, var, value in rows])

    @staticmethod
    def _build(rows):
        from lsms_library.ehcvm_participation import from_yaml
        return from_yaml('Mali', '2018-19', rows.set_index(['t', 'i'])).reset_index()

    def test_answer_absence_and_campaign_disagreement(self, rows):
        out = self._build(rows).set_index(['i', 'activity'])
        assert out.index.is_unique and len(out) == 9
        assert out['Routing'].isna().all() and set(out['visit']) == {1}
        assert out.loc[('a', 'crops'), 'Response'] == 'no'
        assert out.loc[('a', 'crops'), 'Code'] == '0'
        assert out.loc[('a', 'livestock'), 'Response'] == 'yes'
        assert out.loc[('a', 'livestock'), 'Question'] == 's17_me_mli2018.s17q00'
        assert out.loc[('b', 'crops'), 'Response'] == 'yes'
        assert out.loc[('b', 'fishing'), 'Code'] == '2'
        # Missing roster, blank species answer, missing fishing row and blank fishing row.
        for key in [('c', 'crops'), ('b', 'livestock'), ('a', 'fishing'), ('c', 'fishing')]:
            assert out.loc[key, 'Response'] == 'unobserved'
            assert pd.isna(out.loc[key, 'Code'])
        assert out['Season'].dropna().to_dict() == {('a', 'crops'): '2017/18'}

    def test_a_blank_gate_in_an_agreed_group_has_no_season(self, rows):
        rows.loc[3, 's16Aq00'] = np.nan
        crop = self._build(rows).set_index(['i', 'activity']).loc[('a', 'crops')]
        assert crop['Response'] == 'unobserved'
        assert pd.isna(crop['Season'])

    @pytest.mark.parametrize('row,field,value,match', [
        (0, 't', '2018', 'another wave'),
        (0, '_fp_file', 'other', 'unknown source'),
        (0, 's17q00', 1, 's17q00 on'),
        (0, 's00q08', np.nan, 'interview results'),
        (0, 's00q08', 3, 'outside interviewed'),
        (0, 'i', 'b', 'repeated cover'),
        (3, 'vague', 2, 'differs from cover'),
        (9, 's18q01', np.nan, 'no s18q01'),
    ])
    def test_bad_source(self, rows, row, field, value, match):
        rows.loc[row, field] = value
        with pytest.raises(ValueError, match=match):
            self._build(rows)

    def test_livestock_card_must_match_in_full(self, rows, monkeypatch):
        read = fp.read_labels
        monkeypatch.setattr(fp, 'read_labels', lambda path: {
            **read(path), 's17q00': {'1': 'Poss', '2': 'Ne poss'}})
        with pytest.raises(ValueError, match='value labels.*s17q00'):
            self._build(rows)
        assert fp.label_class('Poss') is None

    @pytest.mark.parametrize('entry', ['Mali/2018-19/_/mapping.py',
                                       'Senegal/2018-19/_/farm_participation.py'])
    def test_period_choices_reach_both_build_routes(self, monkeypatch, entry):
        from lsms_library import _build_registry, ehcvm_participation as eh
        fingerprint = _build_registry.framework_imports_fingerprint.__wrapped__
        paths = (str(countries_root() / entry),)
        original = fingerprint(paths)
        key = (entry.split('/')[0], '2018-19')
        monkeypatch.setitem(eh._RELEASES, key, eh._RELEASES[key]._replace(groups=()))
        assert original and fingerprint(paths) != original

    def test_shared_livestock_card_reaches_eaci(self, monkeypatch):
        from lsms_library import _build_registry, _participation_files
        fingerprint = _build_registry.framework_imports_fingerprint.__wrapped__
        paths = (str(countries_root() / 'Mali/2017-18/_/mapping.py'),)
        original = fingerprint(paths)
        monkeypatch.setitem(_participation_files.FRENCH_ANIMALS, '1', 'changed')
        assert original and fingerprint(paths) != original


def test_mali_parcel_copies_retain_missing_positions_and_agree_with_covers():
    from lsms_library.local_tools import get_formatting_functions
    hook = get_formatting_functions(countries_root() / 'Mali' / '2017-18' / '_' / 'mapping.py',
                                    '_eaci17_gates')['_check_fp_copies']
    crop = 's11bq00_exploite_ldp1'
    other = 's07cq00_exploite'
    parcel = 'eaci17_s07c2p2'
    screens = {
        'eaci17_s00p1': _screen('p1', [('a', {'s11bq00': 1})]),
        'eaci17_s00p2': _screen('p2', [('a', {'s8aq00': 2})]),
        parcel: _screen(parcel, [
            ('a', {crop: 1, other: 1, 's8aq00': 2, 'resultat_iview': 1}),
            ('a', {crop: np.nan, other: np.nan, 's8aq00': np.nan, 'resultat_iview': np.nan}),
            ('extra', {crop: 1, other: 1, 's8aq00': np.nan, 'resultat_iview': 2}),
        ]),
    }
    hook(screens)
    frame = screens[parcel].frame
    frame.iloc[1, frame.columns.get_loc(other)] = 1
    with pytest.raises(ValueError, match='crop copies differ'):
        hook(screens)
    frame.iloc[1, frame.columns.get_loc(other)] = np.nan
    frame.loc['a', 's8aq00'] = 1
    with pytest.raises(ValueError, match='s8aq00.*differ'):
        hook(screens)


ETHIOPIA_2021 = countries_root() / 'Ethiopia' / '2021-22' / '_'
ETHIOPIA_LABELS = {'saq13': {'1': 'YES', '2': 'NO'}, 's12cq01': {'1': '1. YES', '2': '2. NO'}}


@pytest.fixture
def ethiopia_hook(monkeypatch):
    import importlib.util
    spec = importlib.util.spec_from_file_location(
        '_ethiopia2347_mapping', ETHIOPIA_2021 / 'mapping.py')
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    monkeypatch.setattr(fp, 'read_labels', lambda path: ETHIOPIA_LABELS)
    monkeypatch.setattr(fp, 'load_spine', lambda country_dir: {
        '2021-22': {'cover': 4, 'outside_cover': 0, 'not_interviewed': 0}})
    return module


def _ethiopia_rows(cover=(('a', 1), ('b', 2), ('c', 2), ('d', 2)),
                   screen=(('b', 1), ('c', 2), ('d', np.nan))):
    rows = [{'t': '2021-22', 'i': i, '_fp_file': 'cover', 'saq13': q, 's12cq01': np.nan}
            for i, q in cover]
    rows += [{'t': '2021-22', 'i': i, '_fp_file': 'screen', 'saq13': np.nan, 's12cq01': a}
             for i, a in screen]
    return pd.DataFrame(rows).set_index(['t', 'i'])


class TestEthiopiaHook:
    """GH #2347: section 12C Q1, routed by cover Q13 (no data is read here)."""

    def test_the_four_states_are_kept_apart(self, ethiopia_hook):
        out = ethiopia_hook.farm_participation(_ethiopia_rows())
        assert out['Response'].droplevel(['t', *fp.INDEX[2:]]).to_dict() == {
            'a': 'not-asked', 'b': 'yes', 'c': 'no', 'd': 'no-answer'}
        assert out['Routing'].dropna().droplevel(['t', *fp.INDEX[2:]]).to_dict() == {
            'a': 'sect_cover_hh_w5.saq13 = 1'}
        assert set(out['Question']) == {'sect12c_q1_hh_w5.s12cq01'}
        # the form names no season, and asks about the last 12 months only
        assert out['Season'].isna().all()
        assert out['Retrospective'].notna().all() and out['Retrospective'].eq(False).all()
        # a cropping screen only: no row under another activity
        assert set(out.index.droplevel(['t', 'i'])) == {('crops', '12_months', 'cover', 1)}

    @pytest.mark.parametrize('frame,match', [
        (lambda: _ethiopia_rows().assign(_fp_file='other'), 'no known file'),
        (lambda: _ethiopia_rows().rename(index={'2021-22': '2018-19'}, level='t'), 'another wave'),
        (lambda: _ethiopia_rows().assign(saq13=2.0), 'saq13 on a screen row'),
        (lambda: _ethiopia_rows().assign(s12cq01=np.nan), 'no s12cq01 on any'),
        (lambda: _ethiopia_rows(cover=()), 'no saq13 on any'),
        (lambda: _ethiopia_rows(screen=(('b', 1), ('b', 1), ('c', 2), ('d', 2))), 'repeats a household'),
        (lambda: _ethiopia_rows(cover=(('a', np.nan), ('b', 2), ('c', 2), ('d', 2))), 'no Yes or No'),
        (lambda: _ethiopia_rows(cover=(('a', 9), ('b', 2), ('c', 2), ('d', 2))), 'no Yes or No'),
        # a household sent to section 12C with no row, and one with a row it was not sent to
        (lambda: _ethiopia_rows(screen=(('b', 1), ('c', 2))), 'does not hold exactly'),
        (lambda: _ethiopia_rows(screen=(('a', 2), ('b', 1), ('c', 2), ('d', 2))), 'does not hold exactly'),
        (lambda: _ethiopia_rows(cover=(('b', 2), ('c', 2), ('d', 2))), 'spine counts'),
    ])
    def test_the_hook_refuses(self, ethiopia_hook, frame, match):
        with pytest.raises(ValueError, match=match):
            ethiopia_hook.farm_participation(frame())


@pytest.mark.parametrize('name, keys', [
    ('household_crop_production', ['field_id', 'crop_id']),
    ('household_livestock', ['livestock_code']),
])
def test_ethiopia_roster_rejects_bad_keys(ethiopia_hook, name, keys):
    hook = getattr(ethiopia_hook, name)
    row = ['2021-22', 'home', *['1'] * len(keys)]
    for rows in ([row, row], [[*row[:-1], None]]):
        df = pd.DataFrame(rows, columns=['t', 'i', *keys]).set_index(['t', 'i', *keys])
        with pytest.raises(ValueError, match='missing or repeated'):
            hook(df)


def test_ethiopia_crop_input_answers_follow_the_labels(ethiopia_hook, monkeypatch):
    # Deliberately reverse the codes. A third response must not become a No.
    labels = {'s12cq01b': {'7': 'Maize'}, 's12cq02b': {'2': 'Hectare'},
              's12cq07b': {'3': 'Kg'}}
    labels.update({f's12cq08{x}': {'1': 'No', '2': 'Yes', '3': 'Unknown'} for x in 'abcde'})
    monkeypatch.setattr(fp, 'read_labels', lambda path: labels)
    idx = pd.MultiIndex.from_product([['2021-22'], ['home'], ['1'], ['1', '2', '3']],
                                     names=['t', 'i', 'field_id', 'crop_id'])
    df = pd.DataFrame({'CropCode': 7, 'AreaUnitCode': 2, 'UnitCode': 3,
                       'ReportedArea': np.nan, 'AreaUnitOther': None, 'Quantity': np.nan,
                       'UsedFertilizer': 2, 'UsedImprovedSeed': 2, 'UsedHiredLabor': 2,
                       'UsedCropProtection': 2, 'UsedIrrigation': [1, 2, np.nan]}, index=idx)
    out = ethiopia_hook.household_crop_production(df)
    assert out.UsedIrrigation.array.equals(pd.array([False, True, None], dtype='boolean'))
    with pytest.raises(ValueError, match='expected Yes or No in s12cq08c'):
        ethiopia_hook.household_crop_production(df.assign(UsedImprovedSeed=3))
    with pytest.raises(ValueError, match='unlabelled code in s12cq07b'):
        ethiopia_hook.household_crop_production(df.assign(UnitCode=99))


# ---------------------------------------------------------------------------
# data-gated: every count the build serves
# ---------------------------------------------------------------------------

def _wave(cover, outside, not_interviewed, responses, disagreements=None):
    return {'cover': cover, 'outside_cover': outside, 'not_interviewed': not_interviewed,
            'households': cover + outside, 'responses': responses,
            'disagreements': disagreements or {}}


# Each wave's full attrs record: the spine counts, the Response count of every
# question (only non-zero counts are recorded) and the disagreement counts.
# Matched exactly, so a routing change that moves rows between two states fails
# here (review of PR #2267, F3).  The counts are those of the cold build the
# review re-derived from raw on every row, less the 144 visit-2 rows of the
# interview_status 5 households, now unobserved (ruling F1, 2026-12-22).  Where
# a count is the design note's (SkunkWorks/farm_participation.org, section 1),
# the comment says so.
DELIVERED = {
    'Malawi': {
        # IHS2's gates head the agriculture modules, released together in Filters
        '2004-05': _wave(11280, 0, 0, {
            'crops/dimba/agriculture-module/1': {'no': 7630, 'unobserved': 28, 'yes': 3622},
            'crops/rainy/agriculture-module/1': {
                'no': 1462, 'no-answer': 3, 'unobserved': 28, 'yes': 9787},
            'livestock/12_months/agriculture-module/1': {
                'no': 4191, 'unobserved': 28, 'yes': 7061},
            'permanent_crops/unstated/agriculture-module/1': {
                'no': 6728, 'unobserved': 28, 'yes': 4524},
        }),
        '2010-11': _wave(12271, 0, 0, {
            'crops_or_land/dimba/cover/1': {
                'no': 7857, 'no-answer': 1, 'not-asked': 3246, 'unobserved': 1, 'yes': 1166},
            # the note: X03 7,487 / 1,537 + Full_Sample X10 2,611 / 636
            'crops_or_land/rainy/cover/1': {'no': 2173, 'yes': 10098},
            'fishing_or_fish_trading/12_months/cover/1': {'no': 12037, 'yes': 234},
            # Module R, the agriculture form
            'livestock/12_months/agriculture-module/1': {
                'no': 4689, 'no-answer': 2, 'not-asked': 1870, 'yes': 5710},
            'livestock/12_months/cover/1': {'no': 6704, 'yes': 5567},
            'permanent_crops/12_months/cover/1': {
                'no': 6752, 'no-answer': 1, 'not-asked': 3246, 'unobserved': 1, 'yes': 2271},
            'permanent_crops/6_months/cover/1': {
                'no': 2799, 'not-asked': 9021, 'unobserved': 3, 'yes': 448},
        }, {'livestock/12_months': {'agriculture-module@1|cover@1': 407}}),
        '2013-14': _wave(4000, 0, 0, {
            # 17 interview_status 5 households (14 No, 3 blank) unobserved
            'crops/dimba/cover/2': {'no': 3176, 'unobserved': 17, 'yes': 807},
            'crops_or_land/rainy/cover/1': {'no': 939, 'yes': 3061},
            # the note: X16 blank on Panel B, X22 blank on Panel A
            'fishing_or_fish_trading/12_months/cover/1': {'no': 2001, 'not-asked': 1967, 'yes': 32},
            'fishing_or_fish_trading/12_months/cover/2': {'no': 1941, 'not-asked': 2033, 'yes': 26},
            'livestock/12_months/agriculture-module/1': {
                'no': 1252, 'no-answer': 79, 'not-asked': 781, 'yes': 1888},
            'livestock/12_months/cover/1': {'no': 2093, 'no-answer': 1, 'yes': 1906},
            'permanent_crops/12_months/cover/2': {'no': 2532, 'unobserved': 17, 'yes': 1451},
        }, {'livestock/12_months': {'agriculture-module@1|cover@1': 2}}),
        '2016-17': _wave(14955, 0, 0, {
            'crops/dimba/cover/2': {'no': 2070, 'not-asked': 12447, 'unobserved': 22, 'yes': 416},
            'crops_or_land/dimba/cover/1': {'no': 11371, 'not-asked': 2508, 'yes': 1076},
            'crops_or_land/rainy/cover/1': {'no': 3391, 'yes': 11564},
            # the note: IHS4 X09 415 / 12,032, panel X16 76 / 2,426; the 6
            # blank Panel B X16 unobserved (ruling Q1 (b))
            'fishing_or_fish_trading/12_months/cover/1': {'no': 14458, 'unobserved': 6, 'yes': 491},
            'fishing_or_fish_trading/12_months/cover/2': {
                'no': 2420, 'not-asked': 12447, 'unobserved': 22, 'yes': 66},
            'livestock/12_months/cover/1': {'no': 8744, 'yes': 6211},
            'permanent_crops/12_months/cover/1': {'no': 9624, 'not-asked': 2508, 'yes': 2823},
            'permanent_crops/12_months/cover/2': {
                'no': 1780, 'not-asked': 12447, 'unobserved': 22, 'yes': 706},
        }, {'fishing_or_fish_trading/12_months': {'cover@1|cover@2': 65}}),
        '2019-20': _wave(14612, 0, 0, {
            # 22 interview_status 5 households, X14 blank on all 22: unobserved
            'crops/dimba/cover/2': {'no': 2811, 'not-asked': 11434, 'unobserved': 22, 'yes': 345},
            'crops_or_land/dimba/cover/1': {'no': 9480, 'not-asked': 3178, 'yes': 1954},
            'crops_or_land/rainy/cover/1': {'no': 3475, 'yes': 11137},
            'fishing_or_fish_trading/12_months/cover/1': {'no': 14142, 'yes': 470},
            'livestock/12_months/cover/1': {'no': 8037, 'yes': 6575},
            'permanent_crops/12_months/cover/1': {'no': 7298, 'not-asked': 3178, 'yes': 4136},
            'permanent_crops/12_months/cover/2': {
                'no': 2340, 'not-asked': 11434, 'unobserved': 22, 'yes': 816},
        }),
        # X19b follows a No to X10 by design: no disagreement (ruling 6)
        # One visit in 2024 (ruling G1, 2026-12-22): every question at visit 1;
        # X06 + X15 and X09b + X19b are one question each, two sources.
        '2024-25': _wave(14836, 0, 0, {
            'crops/dimba/cover/1': {'no': 2321, 'not-asked': 12073, 'yes': 442},
            'crops_or_land/dimba/cover/1': {'no': 9919, 'not-asked': 2763, 'yes': 2154},
            # the note: X09b 307 / 2,603, 68 routed and blank (9,095 routed past);
            # X19b 95 / 557, 26 routed and blank (2,085 routed past)
            'crops_or_land/past_5_seasons/cover/1': {
                'no': 2603 + 557, 'no-answer': 68 + 26, 'not-asked': 9095 + 2085, 'yes': 307 + 95},
            'crops_or_land/rainy/cover/1': {'no': 3818, 'yes': 11018},
            'fishing/12_months/cover/1': {'no': 14423, 'yes': 413},
            'livestock/12_months/cover/1': {'no': 8166, 'yes': 6670},
            # X06 7,830 / 4,243 and X15 1,800 / 963
            'permanent_crops/12_months/cover/1': {'no': 7830 + 1800, 'yes': 4243 + 963},
        }),
    },
    'Burkina_Faso': {
        '2018-19': _wave(7010, 0, 0, {
            'crops/campaign/plot-roster/1': {'no': 4, 'yes': 4559, 'unobserved': 2447},
            'livestock/12_months/agriculture-module/1': {'yes': 4535, 'unobserved': 2475},
        }),
        # the explicit No of the e92cd6f77 table: 2,817 cross-section + 1,117 panel
        '2021-22': _wave(10403, 0, 0, {
            'crops/campaign/plot-roster/1': {'no': 2817 + 1117, 'yes': 6469}}),
    },
    'Mali': {
        '2014-15': _wave(3804, 0, 0, {
            'crops/current/cover/1': {'yes': 2299, 'no': 1505},
            'fishing/12_months/agriculture-module/1': {'yes': 185, 'no': 3577, 'no-answer': 42},
            'agriculture/current/cover/2': {'yes': 2, 'no': 1463, 'not-asked': 2339},
            'livestock/current/cover/2': {'yes': 105, 'no': 1358, 'not-asked': 2341},
            'permanent_crops/12_months/agriculture-module/2': {
                'yes': 222, 'no': 2118, 'not-asked': 1463, 'unobserved': 1},
            'livestock/current/agriculture-module/2': {
                'yes': 2067, 'no': 378, 'not-asked': 1358, 'unobserved': 1},
            'fishing/3_months/agriculture-module/2': {'yes': 159, 'no': 3639, 'no-answer': 6},
        }, {'livestock/current': {'agriculture-module@2|cover@2': 2}}),
        '2017-18': _wave(8390, 8, 0, {
            'crops/current/cover/1': {'yes': 6293 + 8, 'no': 2097},
            'livestock/current/agriculture-module/2': {'yes': 6100 + 7, 'no': 2290, 'unobserved': 1},
            'fishing/12_months/agriculture-module/2': {'yes': 476, 'no': 7909, 'unobserved': 5 + 8},
        }),
        '2018-19': _wave(6602, 0, 0, {
            'crops/campaign/plot-roster/1': {'yes': 3215, 'unobserved': 3387},
            'livestock/12_months/agriculture-module/1': {'yes': 3788, 'unobserved': 2814},
            'fishing/12_months/agriculture-module/1': {'yes': 224, 'no': 6378},
        }),
        '2021-22': _wave(6143, 0, 0, {
            'crops/campaign/plot-roster/1': {'no': 3286, 'yes': 2857}}),
    },
    'Niger': {
        '2018-19': _wave(6024, 0, 0, {
            'crops/campaign/plot-roster/1': {'no': 1, 'yes': 3618, 'unobserved': 2405},
            'livestock/12_months/agriculture-module/1': {'yes': 3923, 'unobserved': 2101},
        }),
        '2021-22': _wave(6622, 0, 0, {
            'crops/campaign/plot-roster/1': {'yes': 3468, 'unobserved': 3154},
        }),
    },
    'Benin': {
        '2018-19': _wave(8012, 0, 0, {
            'crops/campaign/plot-roster/1': {'yes': 3775, 'unobserved': 4237},
            'livestock/12_months/agriculture-module/1': {'yes': 3651, 'unobserved': 4361},
            'fishing/12_months/agriculture-module/1': {'yes': 201, 'no': 7811},
        }),
        '2021-22': _wave(8032, 0, 0, {
            'crops/campaign/plot-roster/1': {'yes': 3687, 'unobserved': 4345},
            'fishing/12_months/agriculture-module/1': {'yes': 161, 'no': 7871},
        }),
    },
    'Senegal': {
        '2018-19': _wave(7156, 0, 0, {
            'crops/campaign/plot-roster/1': {'yes': 2892, 'no': 31, 'unobserved': 4233},
            'livestock/12_months/agriculture-module/1': {'yes': 3878, 'unobserved': 3278},
            'fishing/12_months/agriculture-module/1': {'yes': 128, 'no': 7027, 'unobserved': 1},
        }),
        '2021-22': _wave(7120, 0, 0, {
            'crops/campaign/plot-roster/1': {'yes': 2650, 'unobserved': 4470},
            'fishing/12_months/agriculture-module/1': {'yes': 101, 'no': 7019},
        }),
    },
    'Togo': {
        '2018': _wave(6171, 0, 0, {
            'crops/campaign/plot-roster/1': {'yes': 3495, 'unobserved': 2676},
            'livestock/12_months/agriculture-module/1': {'yes': 2596, 'unobserved': 3575},
            'fishing/12_months/agriculture-module/1': {'yes': 64, 'no': 6104, 'unobserved': 3},
        }),
        '2021-22': _wave(6462, 0, 0, {
            'crops/campaign/plot-roster/1': {'yes': 3772, 'unobserved': 2690},
        }),
    },
    'CotedIvoire': {
        '2018-19': _wave(12992, 0, 0, {
            'crops/campaign/plot-roster/1': {'yes': 7063, 'unobserved': 5929},
            'livestock/12_months/agriculture-module/1': {'yes': 3030, 'unobserved': 9962},
            'fishing/12_months/agriculture-module/1': {'yes': 241, 'no': 12751},
        }),
        '2021-22': _wave(12965, 0, 728, {
            'crops/campaign/plot-roster/1': {'yes': 7569, 'no': 5396},
            'livestock/12_months/agriculture-module/1': {'yes': 2675, 'no': 10290},
            'fishing/12_months/agriculture-module/1': {'yes': 124, 'no': 12841},
        }),
    },
    'Guinea-Bissau': {
        '2018-19': _wave(5351, 0, 0, {
            'crops/campaign/plot-roster/1': {'yes': 3615, 'unobserved': 1736},
            'livestock/12_months/agriculture-module/1': {'yes': 3521, 'unobserved': 1830},
            'fishing/12_months/agriculture-module/1': {'yes': 932, 'no': 4419},
        }),
        '2021-22': _wave(5351, 0, 0, {
            'crops/campaign/plot-roster/1': {'yes': 3580, 'no': 1771},
            'fishing/12_months/agriculture-module/1': {'yes': 734, 'no': 4617},
        }),
    },
    # Counted from the raw files before the build (2026-12-23).
    'Tanzania': {
        # V-2, U-2 and the comparisons with the farm forms checked 2026-12-28.
        # SEC_A_T: two households blank throughout; the strays 4, 3, 7, 3 and 5
        # are no-answer with their Code.
        '2008-09': _wave(3265, 0, 0, {
            'crops/current/cover/1': {'no': 948, 'no-answer': 2 + 1, 'yes': 2314},
            'land_not_cultivated/current/cover/1': {'no': 2720, 'no-answer': 2, 'yes': 543},
            'crops_or_land/long_rainy/cover/1': {'no': 1000, 'no-answer': 2, 'yes': 2263},
            'crops_or_land/short_rainy/cover/1': {'no': 1680, 'no-answer': 2 + 1, 'yes': 1582},
            'livestock/12_months/cover/1': {'no': 1584, 'no-answer': 2 + 1, 'yes': 1678},
            'fishing/12_months/cover/1': {'no': 3110, 'no-answer': 2 + 2, 'yes': 151},
        }),
        '2010-11': _wave(3924, 0, 0, {
            'crops/current/cover/1': {'no': 1346, 'yes': 2578},
            'land_not_cultivated/current/cover/1': {'no': 3441, 'yes': 483},
            'crops_or_land/long_rainy/cover/1': {'no': 1371, 'yes': 2553},
            'crops_or_land/short_rainy/cover/1': {'no': 1784, 'yes': 2140},
            'livestock/12_months/cover/1': {'no': 1964, 'yes': 1960},
            'fishing_or_fish_trading/12_months/cover/1': {'no': 3775, 'yes': 149},
            'crops_or_land/long_rainy/plot-roster/1': {'no': 138, 'unobserved': 1156, 'yes': 2630},
            'livestock/12_months/agriculture-module/1': {
                'no': 834, 'unobserved': 1156, 'yes': 1934},
        }, {'crops_or_land/long_rainy': {'cover@1|plot-roster@1': 86},
            'livestock/12_months': {'agriculture-module@1|cover@1': 147}}),
        # FILTERS lacks 171 cover households and has six with no U-2.
        '2012-13': _wave(5010, 6, 0, {
            'crops/current/cover/1': {'no': 1780, 'unobserved': 6, 'yes': 3230},
            'land_not_cultivated/current/cover/1': {'no': 4512, 'unobserved': 6, 'yes': 498},
            'crops_or_land/long_rainy/cover/1': {'no': 1743, 'unobserved': 6, 'yes': 3267},
            'crops_or_land/short_rainy/cover/1': {'no': 2233, 'unobserved': 6, 'yes': 2777},
            'livestock/12_months/cover/1': {'no': 2846, 'unobserved': 6, 'yes': 2164},
            'fishing/12_months/cover/1': {'no': 4872, 'unobserved': 6, 'yes': 138},
            'fish_trading/12_months/cover/1': {'no': 4844, 'unobserved': 6, 'yes': 166},
            'crops_or_land/long_rainy/plot-roster/1': {
                'no': 29, 'unobserved': 1604 + 171, 'yes': 3212},
            'fishing_or_fish_trading_or_processing/12_months/agriculture-module/1': {
                'no': 1986, 'unobserved': 2732 + 171, 'yes': 127},
        }, {'crops_or_land/long_rainy': {'cover@1|plot-roster@1': 37}}),
        # Both samples release U-2. Keep the Extended counts visible.
        '2014-15': _wave(3352 + 989, 0, 0, {
            'crops/current/cover/1': {'no': 1286 + 375, 'yes': 2066 + 614},
            'land_not_cultivated/current/cover/1': {'no': 3181 + 922, 'yes': 171 + 67},
            'crops_or_land/long_rainy/cover/1': {'no': 1265 + 367, 'yes': 2087 + 622},
            'crops_or_land/short_rainy/cover/1': {'no': 1478 + 422, 'yes': 1874 + 567},
            'livestock/12_months/cover/1': {'no': 1984 + 612, 'yes': 1368 + 377},
            'fishing/12_months/cover/1': {'no': 3289 + 971, 'yes': 63 + 18},
            'fish_trading/12_months/cover/1': {'no': 3241 + 954, 'yes': 111 + 35},
            'crops_or_land/long_rainy/plot-roster/1': {
                'no': 7 + 5, 'not-asked': 362, 'unobserved': 1256, 'yes': 2089 + 622},
        }, {'crops_or_land/long_rainy': {'cover@1|plot-roster@1': 7 + 2}}),
        '2020-21': _wave(4709, 0, 0, {
            'crops/current/cover/1': {'no': 1943, 'no-answer': 1, 'yes': 2765},
            'land_not_cultivated/current/cover/1': {'no': 4150, 'no-answer': 1, 'yes': 558},
            'crops_or_land/long_rainy/cover/1': {'no': 2133, 'no-answer': 1, 'yes': 2575},
            'crops_or_land/short_rainy/cover/1': {'no': 2927, 'no-answer': 1, 'yes': 1781},
            'livestock/12_months/cover/1': {'no': 2640, 'no-answer': 1, 'yes': 2068},
        }),
    },
    # GH #2347: the catalogue's 363 Yes, 2,507 No and 5 blank; the 2,084 others
    # completed a post-planting questionnaire (cover Q13) and were not asked.
    'Ethiopia': {
        '2021-22': _wave(4959, 0, 0, {
            'crops/12_months/cover/1': {
                'no': 2507, 'no-answer': 5, 'not-asked': 2084, 'yes': 363}}),
    },
}


def _delivered(country):
    """The served table.  Skip ONLY where the microdata is absent.

    A refusal (a spine count, a copy or bridge check, a Mali marker) raises
    ``ValueError`` and a failed wave script arrives as ``CalledProcessError``;
    both must fail the test, never skip it (review of PR #2267, F2).
    """
    import lsms_library as ll
    try:
        return ll.Country(country).farm_participation()
    except FileNotFoundError as e:               # pragma: no cover - no microdata
        pytest.skip(f'{country} farm_participation: microdata not here: {e}')


@pytest.mark.requires_s3
@pytest.mark.parametrize('country', COUNTRIES)
def test_delivered(country):
    df = _delivered(country)
    rec = df.attrs[fp.ATTRS_KEY][country]
    want = DELIVERED[country]
    flat = df.reset_index()
    if country == 'Tanzania':
        # sample() has no cluster for the six round-3 households outside the
        # cover, and none for 59 of 2014-15 (GH #323)
        blank = flat[flat['v'].isna()].groupby('t')['i'].nunique().to_dict()
        assert blank == {'2012-13': 6, '2014-15': 59}
        assert rec.pop('2019-20')['not_served'] == fp.load_not_served(
            countries_root() / country)['2019-20']
    elif country == 'Mali':
        # The parcel extract adds eight households to 2017-18. The clusters
        # of all interviewed covers, including 2021-22, are still required.
        outside = flat[flat['v'].isna()]
        assert len(outside) == 24 and set(outside['t']) == {'2017-18'}
        assert outside.groupby('i').size().value_counts().to_dict() == {3: 8}
        assert outside['Response'].value_counts().to_dict() == {'yes': 15, 'unobserved': 9}
    else:
        assert flat['v'].notna().all()
    assert set(flat['Response']) <= set(fp.RESPONSES)
    assert set(rec) == set(want)
    if country == 'Malawi':
        # the 2024 IHPS made one visit: nothing in 2024-25 is visit 2 (ruling G1)
        assert set(flat.loc[flat['t'].eq('2024-25'), 'visit']) == {1}
    for t in want:
        assert set(rec[t]['responses']) == set(want[t]['responses']), t
        for question, counts in want[t]['responses'].items():
            assert rec[t]['responses'][question] == counts, (t, question)
        assert rec[t] == want[t], t


@pytest.mark.requires_s3
@pytest.mark.parametrize('country,agreed', [
    ('Burkina_Faso', 0), ('Mali', 1566), ('Niger', 1781), ('Benin', 1820),
    ('Senegal', 2923), ('Togo', 1752), ('CotedIvoire', 3535), ('Guinea-Bissau', 0),
])
def test_ehcvm_sample_and_crop_period(country, agreed):
    """Match every question to sample after the panel walk, including explicit No."""
    from lsms_library import Country
    flat = _delivered(country).reset_index()
    with held(f'{country} sample'):
        sample = Country(country).sample(waves=list(DELIVERED[country])).reset_index()
    joined = flat.merge(sample[['t', 'i', 'v']], how='outer', on=['t', 'i'],
                        validate='many_to_one', suffixes=('', '_sample'), indicator=True)
    both = joined['_merge'].eq('both')
    assert len(joined) == len(flat)
    assert joined.loc[both, 'v'].eq(joined.loc[both, 'v_sample']).all()
    # Only the supplemental EAC-I keys lack a sample row.
    assert joined['_merge'].eq('left_only').equals(joined['v'].isna())
    assert (~both).sum() == (24 if country == 'Mali' else 0)

    assert flat['Retrospective'].notna().all() and not flat['Retrospective'].any()
    assert flat['Routing'].notna().eq(flat['Response'].eq('not-asked')).all()
    assert flat.loc[flat['reference'].ne('campaign'), 'Season'].isna().all()
    ehcvm = flat[flat['t'].isin(['2018', '2018-19', '2021-22'])]
    assert set(ehcvm['visit']) == {1}
    assert ehcvm['Code'].notna().eq(ehcvm['Response'].isin(['yes', 'no'])).all()
    crops = ehcvm[ehcvm['activity'].eq('crops')]
    assert crops.loc[crops['Response'].eq('unobserved'), 'Season'].isna().all()
    early = crops[crops['t'].ne('2021-22')]
    assert early['Season'].value_counts().to_dict() == ({'2017/18': agreed} if agreed else {})
    assert early.loc[early['Response'].eq('no'), 'Code'].eq('0').all()
    later = crops[crops['t'].eq('2021-22')]
    assert later.loc[later['Response'].eq('no'), 'Code'].eq('2').all()
    assert later.loc[later['Code'].notna(), 'Season'].fillna('').eq('2021/22').all()


# interview_status 5, "Panel A - Only Visit 1": no visit 2 took place, so
# the visit-2 answers the release fills for these households are not served
# (ruling F1 on PR #2267, 2026-12-22).  Read from each wave's cover, as the scripts do.
ONLY_VISIT_1 = {'2013-14': ('HH_MOD_A_FILT_13.dta', 'y2_hhid'),
                '2016-17': ('Panel/hh_mod_a_filt_16.dta', 'y3_hhid'),
                '2019-20': ('Panel/hh_mod_a_filt_19.dta', 'y4_hhid')}


@pytest.mark.requires_s3
def test_malawi_serves_no_visit_2_answer_without_a_visit_2():
    import lsms_library as ll
    from lsms_library.local_tools import format_id, get_dataframe
    df = _delivered('Malawi')
    walk = ll.Country('Malawi').updated_ids
    flat = df.reset_index()
    visit2 = flat[flat['visit'].eq(2)]
    served = {}
    for t, (cover, key) in ONLY_VISIT_1.items():
        raw = get_dataframe(str(countries_root() / 'Malawi' / t / 'Data' / cover),
                            convert_categoricals=False, missing_codes=False)
        ids = {format_id(h) for h in raw.loc[raw['interview_status'].eq(5), key]}
        ids = {walk.get(t, {}).get(h, h) for h in ids}      # the served i (one pass)
        rows = visit2[visit2['t'].eq(t) & visit2['i'].isin(ids)]
        assert set(rows['i']) == ids, t                    # every one is served
        answered = rows[~rows['Response'].isin(['unobserved', 'not-asked'])]
        assert answered.empty, answered[['t', 'i', 'activity', 'Response']].head()
        assert rows['Code'].isna().all(), t
        # the only not-asked rows are 2013-14 X22, which Panel A is routed past
        routed = rows[rows['Response'].eq('not-asked')]
        assert set(zip(routed['activity'], routed['Routing'])) <= {
            ('fishing_or_fish_trading', 'HH_MOD_X_13.qx_type = 1')}, t
        served[t] = (len(ids), rows['Response'].value_counts().to_dict())
    assert served == {
        '2013-14': (17, {'unobserved': 34, 'not-asked': 17}),
        '2016-17': (22, {'unobserved': 66}),
        '2019-20': (22, {'unobserved': 44}),
    }


@pytest.fixture(scope='module')
def tanzania():
    return _delivered('Tanzania').reset_index()


@pytest.mark.requires_s3
def test_tanzania_household_and_farm_forms(tanzania):
    """Match each question to its own file and every code to its own household."""
    from lsms_library import Country
    from lsms_library.countries.Tanzania._.tanzania_nps_plots import Y3_HHID_CORRECTIONS
    from lsms_library.local_tools import get_dataframe

    root = countries_root() / 'Tanzania'
    panel = Country('Tanzania').updated_ids
    ext = '2014-15-EXT/Data/TZA_2014_NPS-R4_v03_M_v03_A_EXT_STATA11'
    forms = [
        ('2010-11', 'y2_hhid', '2008-15/Data/NPS-R2', 'NPS-R2', 'HH_SEC_V2.dta', 'AG_FILTERS.dta'),
        ('2012-13', 'y3_hhid', '2008-15/Data/NPS-R3', 'NPS-R3', 'HH_SEC_U2.dta', 'FILTERS.dta'),
        ('2014-15', 'y4_hhid', '2008-15/Data/NPS-R4', 'NPS-R4', 'hh_sec_u2.dta', 'ag_filters.dta'),
        ('2014-15', 'y4_hhid', ext, '2014-15-EXT', 'hh_sec_u2.DTA', 'ag_filters.DTA'),
    ]
    answers = []
    for t, key, folder, prefix, hh_name, ag_name in forms:
        def original(filename):
            raw = get_dataframe(root / folder / filename,
                                convert_categoricals=False, missing_codes=False)
            ids = raw[key]
            if t == '2012-13':
                ids = ids.map(lambda h: Y3_HHID_CORRECTIONS.get(h, h))
            raw.index = ids.map(lambda h: panel.get(t, {}).get(h, h))
            assert raw.index.is_unique
            return raw

        hh, ag = original(hh_name), original(ag_name)
        wave = tanzania.loc[tanzania['t'].eq(t)]
        assert wave['visit'].eq(1).all()
        direct = wave.loc[wave['Question'].str.startswith(f'{prefix}/{Path(hh_name).stem}.')]
        gates = wave.loc[wave['Question'].str.startswith(f'{prefix}/{Path(ag_name).stem}.')]
        assert direct['instrument'].eq('cover').all() and direct['Routing'].isna().all()
        assert set(direct['i']) == set(gates['i']) == set(hh.index) | set(ag.index)
        assert len(hh.index.difference(ag.index)) == (171 if t == '2012-13' else 0)
        assert len(ag.index.difference(hh.index)) == (6 if t == '2012-13' else 0)
        columns = [
            ('crops', 'current', 1), ('land_not_cultivated', 'current', 2),
            ('crops_or_land', 'long_rainy', 3), ('crops_or_land', 'short_rainy', 4),
        ]
        farm = [('ag2a_01', 'crops_or_land', 'long_rainy', 'plot-roster')]
        if t == '2010-11':
            columns += [('livestock', '12_months', 5), ('fishing_or_fish_trading', '12_months', 7)]
            farm.append(('ag10a_01', 'livestock', '12_months', 'agriculture-module'))
        else:
            columns += [('livestock', '12_months', 6), ('fishing', '12_months', 7),
                        ('fish_trading', '12_months', 8)]
        if t == '2012-13':
            farm.append(('lf08_09', 'fishing_or_fish_trading_or_processing',
                         '12_months', 'agriculture-module'))
        stem = 'hh_v20' if t == '2010-11' else 'hh_u20'
        for activity, reference, number in columns:
            var = stem + str(number)
            question = f'{prefix}/{Path(hh_name).stem}.{var}'
            obs = direct.loc[direct['Question'].eq(question)].set_index('i')
            assert obs.index.is_unique and set(obs.index) == set(direct['i'])
            assert obs['activity'].eq(activity).all() and obs['reference'].eq(reference).all()
            assert hh[var].isin([1, 2]).all()
            codes = hh[var].reindex(obs.index)
            assert obs['Code'].astype('string').equals(codes.astype('Int64').astype('string'))
            expected = codes.map({1: 'yes', 2: 'no'}).fillna('unobserved')
            assert obs['Response'].astype('string').equals(expected.astype('string'))
            if reference == 'long_rainy':
                assert set(obs.loc[hh.index, 'Season']) == {f'long rainy season {t[:4]}'}
                assert obs.loc[codes.isna(), 'Season'].isna().all()
            else:
                assert obs['Season'].isna().all()
            if prefix != '2014-15-EXT':
                answers.append(obs.loc[hh.index, 'Response'])
        for var, activity, reference, instrument in farm:
            question = f'{prefix}/{Path(ag_name).stem}.{var}'
            obs = gates.loc[gates['Question'].eq(question)].set_index('i')
            assert obs.index.is_unique and set(obs.index) == set(gates['i'])
            assert obs['activity'].eq(activity).all() and obs['reference'].eq(reference).all()
            assert obs['instrument'].eq(instrument).all()
            codes = ag[var].reindex(obs.index)
            assert obs['Code'].astype('string').equals(codes.astype('Int64').astype('string'))
            expected = codes.map({1: 'yes', 2: 'no'}).fillna('unobserved')
            if prefix == '2014-15-EXT':
                skipped = hh['hh_u205'].reindex(obs.index).eq(2)
                assert skipped.equals(codes.isna())
                expected.loc[skipped] = 'not-asked'
            else:
                assert obs['Routing'].isna().all()
            assert obs['Response'].astype('string').equals(expected.astype('string'))
    assert pd.concat(answers).value_counts().to_dict() == {'yes': 29843, 'no': 52235}


@pytest.mark.requires_s3
def test_tanzania_farm_participation_country_and_feature(tanzania):
    from lsms_library import Country, Feature
    country = Country('Tanzania')
    df = country.farm_participation()
    assert df.index.is_unique and len(df) == 154399
    assert df.reset_index().equals(tanzania)
    stacked = Feature('farm_participation')(['Tanzania'])
    assert list(stacked.index.names) == ['country', 't', 'v', 'i', 'activity', 'reference',
                                         'instrument', 'visit']
    single = stacked.xs('Tanzania', level='country').reorder_levels(df.index.names)
    assert single.sort_index().equals(df.sort_index())
    assert stacked.attrs[fp.ATTRS_KEY] == df.attrs[fp.ATTRS_KEY]
    assert df.attrs[fp.ATTRS_KEY] == tanzania.attrs[fp.ATTRS_KEY]
    for t in ('2010-11', '2012-13', '2014-15'):
        selected = country.farm_participation(waves=[t])
        assert selected.equals(df.loc[df.index.get_level_values('t') == t])


@pytest.mark.requires_s3
def test_tanzania_not_asked_is_certified_by_the_household_form(tanzania):
    skipped = tanzania[tanzania['Response'].eq('not-asked')]
    assert set(skipped['t']) == {'2014-15'} and len(skipped) == 362
    assert set(skipped['Routing']) == {'2014-15-EXT/hh_sec_u2.hh_u205 = 2'}
    # Three of the 362 said they cultivate and were still routed past the form,
    # so not-asked is no evidence of not farming.
    gate = tanzania[tanzania['t'].eq('2014-15') & tanzania['instrument'].eq('cover')
                    & tanzania['activity'].eq('crops') & tanzania['i'].isin(skipped['i'])]
    assert gate['Response'].value_counts().to_dict() == {'no': 359, 'yes': 3}


@pytest.mark.requires_s3
def test_tanzania_no_plot_but_livestock(tanzania):
    # A No about plots never reads as "does not farm": 134 households of round
    # 2 with no long-rains plot own animals.
    wave = tanzania[tanzania['t'].eq('2010-11') & tanzania['instrument'].ne('cover')].pivot(
        index='i', columns='activity', values='Response')
    assert (wave['crops_or_land'].eq('no') & wave['livestock'].eq('yes')).sum() == 134


@pytest.mark.requires_s3
def test_tanzania_seasons(tanzania):
    long = tanzania[tanzania['reference'].eq('long_rainy') & tanzania['Season'].notna()]
    assert long.groupby('t')['Season'].unique().map(list).to_dict() == {
        '2008-09': ['long rainy season 2008'], '2010-11': ['long rainy season 2010'],
        '2012-13': ['long rainy season 2012'], '2014-15': ['long rainy season 2014']}
    short = tanzania[tanzania['reference'].eq('short_rainy') & tanzania['t'].eq('2020-21')]
    assert short['Season'].value_counts().to_dict() == {'OCT-DEC 2019': 971, 'OCT-DEC 2020': 1856}
    first = tanzania[tanzania['reference'].eq('short_rainy') & tanzania['t'].eq('2008-09')]
    assert set(first['Season']) == {'short rainy season 2008'} and len(first) == 3265


@pytest.mark.requires_s3
def test_tanzania_asks_about_no_earlier_season(tanzania):
    # Every question is about now, the last 12 months or one season.
    assert tanzania['Retrospective'].notna().all() and not tanzania['Retrospective'].any()


@pytest.mark.requires_s3
def test_tanzania_corrected_round_3_keys(tanzania):
    import lsms_library as ll
    from lsms_library.countries.Tanzania._.tanzania_nps_plots import Y3_HHID_CORRECTIONS
    key = 'Tanzania::farm_participation::y3-hhid-upd-correction'
    rows = tanzania[tanzania['Derivation'].notna()]
    assert set(rows['Derivation']) == {key} and set(rows['t']) == {'2012-13'} and len(rows) == 18
    assert rows['instrument'].value_counts().to_dict() == {
        'cover': 14, 'agriculture-module': 2, 'plot-roster': 2}
    country = ll.Country('Tanzania')
    inputs = country.derivation_inputs(key).reset_index()
    assert set(inputs['y3_hhid']) == {'1875-105', '2431-105'}
    both = inputs.merge(rows, on=fp.INDEX, validate='one_to_one')
    assert len(both) == len(inputs) == 18
    panel = country.updated_ids.get('2012-13', {})
    expected_ids = both['y3_hhid'].map(Y3_HHID_CORRECTIONS).map(lambda h: panel.get(h, h))
    assert both['i'].astype('string').equals(expected_ids.astype('string'))
    assert both['Question'].str.split('.').str[-1].eq(both['variable']).all()
    assert both.groupby('y3_hhid')['variable'].nunique().eq(9).all()
    assert [None if pd.isna(c) else c for c in both['Code']] == [
        fp.code_str(c) for c in both['code']]


@pytest.mark.requires_s3
def test_tanzania_2019_20_says_why_it_is_empty(tanzania):
    import lsms_library as ll
    with pytest.warns(fp.WaveNotServedWarning, match='not evidence that the households do not farm'):
        df = ll.Country('Tanzania').farm_participation(waves=['2019-20'])
    assert len(df) == 0 and '2019-20' not in set(tanzania['t'])


@pytest.mark.requires_s3
def test_ethiopia_screen_joins_sample_one_to_one():
    """GH #2347: ids and wave of ``sample()``; one row each; no agriculture evidence mixed in."""
    from lsms_library import Country
    df = _delivered('Ethiopia')
    with held('Ethiopia sample'):
        sample = Country('Ethiopia').sample(waves=['2021-22']).reset_index()
    flat = df.reset_index()
    merged = flat.merge(sample[['i', 't', 'v', 'Rural', 'weight']], on=['i', 't'], how='left',
                        validate='one_to_one', suffixes=('', '_sample'), indicator=True)
    assert merged['_merge'].eq('both').all() and merged['v'].eq(merged['v_sample']).all()
    assert len(sample) - len(flat) == 40        # known from the post-planting cover only
    by = merged.groupby(['Rural', 'Response']).size().to_dict()
    assert by == {('Rural', 'yes'): 98, ('Rural', 'no'): 99, ('Rural', 'no-answer'): 4,
                  ('Rural', 'not-asked'): 2084,
                  ('Urban', 'yes'): 265, ('Urban', 'no'): 2408, ('Urban', 'no-answer'): 1}
    assert flat['Routing'].notna().eq(flat['Response'].eq('not-asked')).all()
    assert flat['Season'].isna().all()
    assert flat['Retrospective'].notna().all() and flat['Retrospective'].eq(False).all()
    # The survey report (chapter IX, figure 9.2a): 19% of urban households cropped.
    # Reached with sample()'s weight; the screen file's own pw_w5 gives 18.2%.
    urban = merged[merged['Rural'].eq('Urban') & merged['Response'].isin(['yes', 'no'])]
    share = urban.loc[urban['Response'].eq('yes'), 'weight'].sum() / urban['weight'].sum()
    assert share == pytest.approx(0.1904, abs=5e-4)


def _ethiopia_roster_source(served, filename, keys):
    """Align the served answers to the original lines, including any empty lines."""
    from lsms_library.local_tools import get_dataframe, format_id
    path = ETHIOPIA_2021.parent / 'Data' / filename
    raw = get_dataframe(path, convert_categoricals=False, missing_codes=False)
    labels = get_dataframe(path, categories_only=True)
    lines = pd.MultiIndex.from_arrays(
        [raw[k].map(format_id) for k in ['household_id', *keys]])
    actual = served.droplevel(['v', 't'])
    assert lines.is_unique and actual.index.is_unique
    assert len(lines) == len(actual) and lines.isin(actual.index).all()
    assert set(actual.SourceMember) == {f'6161/{filename}'}
    return actual.reindex(lines).reset_index(drop=True), raw.reset_index(drop=True), labels


@pytest.mark.requires_s3
class TestEthiopiaHouseholdRosters:
    """GH #2436 and #2437. Sections 12C and 12D alongside the crop screen."""

    @pytest.mark.parametrize('table, keys, reference', [
        ('household_crop_production', ['field_id', 'crop_id'], '12_months'),
        ('household_livestock', ['livestock_code'], 'current'),
    ])
    def test_country_and_feature(self, table, keys, reference):
        from lsms_library import Country, Feature
        load = getattr(Country('Ethiopia'), table)
        df = load()
        assert list(df.index.names) == ['i', 't', 'v', *keys]
        assert df.index.is_unique and not df.index.to_frame().isna().any(axis=None)
        assert set(df.index.get_level_values('t')) == {'2021-22'}
        assert set(df.Reference) == {reference}
        assert load(waves=['2021-22']).equals(df)
        assert load(waves=['2018-19']).empty
        stacked = Feature(table)(countries=['Ethiopia'])
        assert list(stacked.index.names) == ['country', 't', 'v', 'i', *keys]
        assert set(stacked.index.get_level_values('country')) == {'Ethiopia'}
        single = stacked.xs('Ethiopia', level='country').reorder_levels(df.index.names)
        assert single.sort_index().equals(df.sort_index())

    def test_crop_lines_and_repeated_area(self):
        from lsms_library import Country
        crops = Country('Ethiopia').household_crop_production()
        df, raw, labels = _ethiopia_roster_source(
            crops, 'sect12c_hh_w5.dta', ['field_id', 'crop_id'])
        for col, var in [('Crop', 's12cq01b'), ('AreaUnit', 's12cq02b'), ('Unit', 's12cq07b')]:
            assert df[col + 'Code'].equals(raw[var].astype('Int64'))
            assert df[col].equals(raw[var].map(labels[var]).astype('string'))
        assert df.ReportedArea.equals(raw.s12cq02a.astype('Float64'))
        assert df.Quantity.equals(raw.s12cq07a.astype('Float64'))
        inputs = ['UsedIrrigation', 'UsedFertilizer', 'UsedImprovedSeed',
                  'UsedCropProtection', 'UsedHiredLabor']
        for col, suffix in zip(inputs, 'abcde'):
            answer = raw['s12cq08' + suffix].map({1: True, 2: False})
            assert df[col].equals(answer.astype('boolean'))
        assert len(df) == 1096 and df.Quantity.gt(0).sum() == 1053
        assert (df.Quantity.eq(0) & df.UnitCode.notna()).sum() == 42
        assert df.drop(columns=['SourceMember', 'Reference']).isna().all(axis=1).sum() == 1
        fields = crops.groupby(level=['t', 'i', 'field_id'])
        assert fields.size().value_counts().to_dict() == {1: 1092, 2: 2}
        assert fields[['ReportedArea', 'AreaUnitCode']].nunique(dropna=False).eq(1).all(axis=None)

    def test_livestock_counts_and_names(self):
        from lsms_library import Country
        livestock = Country('Ethiopia').household_livestock()
        df, raw, labels = _ethiopia_roster_source(
            livestock, 'sect12d_hh_w5.dta', ['Livestock_code'])
        assert df.Species.equals(raw.Livestock_code.map(labels['Livestock_code']).astype('string'))
        assert df.HeadCount.equals(raw.s12dq02.astype('Float64'))
        assert len(df) == 46000 and df.HeadCount.gt(0).sum() == 2071
        assert df.HeadCount.eq(0).sum() == 43817 and df.HeadCount.isna().sum() == 112

    def test_routing_and_overlap_with_the_holder_survey(self):
        from lsms_library import Country
        et = Country('Ethiopia')
        screen = et.farm_participation(waves=['2021-22']).reset_index().set_index(['i', 't', 'v'])
        crops = et.household_crop_production()
        holdings = et.household_livestock().HeadCount.unstack('livestock_code')
        growers = crops.index.droplevel(['field_id', 'crop_id']).unique()
        assert growers.symmetric_difference(screen.index[screen.Response.eq('yes')]).empty
        asked = screen.index[screen.Response.ne('not-asked')]
        assert holdings.index.symmetric_difference(asked).empty
        assert holdings.shape == (2875, 16) and set(holdings) == set(map(str, range(1, 17)))
        positive = holdings.gt(0).any(axis=1)
        zero = holdings.eq(0).sum(axis=1).eq(16)
        blank = holdings.isna().all(axis=1)
        responses = screen.Response.reindex(holdings.index)
        assert responses[positive].value_counts().to_dict() == {'yes': 256, 'no': 461}
        assert responses[zero].value_counts().to_dict() == {'yes': 106, 'no': 2045}
        assert responses[blank].value_counts().to_dict() == {'yes': 1, 'no': 1, 'no-answer': 5}
        main_crops = et.crop_production(waves=['2021-22']).index.get_level_values('i')
        main_livestock = et.livestock(waves=['2021-22']).index.get_level_values('i')
        assert not growers.get_level_values('i').isin(main_crops).any()
        overlap = holdings.index.get_level_values('i').isin(main_livestock)
        assert overlap.sum() == 8 and zero[overlap].sum() == 5 and blank[overlap].sum() == 3
