"""Ethiopia ``crop_disposition``: the shares, section 12 and ``use_timing`` (issue 2125).

Rulings @ligon 2026-12-21 and 2026-12-23: a proportion is a row of its own under a use
name of its own, with ``Percent``, a ``percent_of`` column naming the denominator and a
``use_timing`` column, and no index change.  What must never happen is that a share is added
or valued as an amount: ``TestAShareIsNoAmount`` holds the rules without microdata,
``TestServed`` on the released files.
"""
import contextlib
import runpy
import warnings

import numpy as np
import pandas as pd
import pytest
import yaml

import lsms_library.crop_disposition as cd
from lsms_library import crop_valuation as V
from lsms_library import quantity_audit as qa
from lsms_library.crop_disposition_uses import PERCENT_OF, USE_TIMINGS, SHARE_USES, is_share
from lsms_library.paths import countries_root

ETH = countries_root() / 'Ethiopia'
AMOUNTS = ['Quantity', 'u', 'u_native', 'u_source', 'Quantity_kg', 'Quantity_g', 'Value']
W123 = ('2011-12', '2013-14', '2015-16')
W45 = ('2018-19', '2021-22')
PERIOD_KEY = 'Ethiopia::crop_disposition::sect12-period'
TENTHS_KEY = 'Ethiopia::crop_disposition::sect12-loss-tenths'
S12_SALE = 'Ethiopia::crop_production::sect12-sale-period'

#: What each box of the proportion question is, by a word of its variable label.
LABEL = {'share_consumed': 'consumption', 'share_sold': 'sale', 'share_seed': 'seed',
         'share_paid_in_kind': ('kind', 'reimbursements'), 'share_animal_feed': 'animal feed',
         'share_other': 'other'}


@pytest.fixture(scope='module')
def mod():
    return runpy.run_path(str(ETH / '_' / 'ethiopia_crop_disposition.py'))


@contextlib.contextmanager
def _quiet():
    with warnings.catch_warnings():
        warnings.simplefilter('ignore')
        yield


def _held(build):
    """*build()* with its warnings silenced; a skip only where a source is not held."""
    with _quiet():
        try:
            return build()
        except FileNotFoundError:                 # pragma: no cover - no microdata
            pass
    pytest.skip('an Ethiopia source file is not held here')


# ---------------------------------------------------------------------------
# no microdata
# ---------------------------------------------------------------------------

def _row(i, use, q=None, u=None, *, value=None, percent=None, obs='reported:s11:1:1',
         t='2013-14', crop='Avocado', response='reported'):
    return dict(t=t, v='A', i=i, j=crop, production_obs=obs, use=use, Quantity=q, u=u,
                condition=None, Quantity_kg=None, Value=value, Percent=percent,
                Response=response, source_variable='x')


def _frame(rows):
    df = pd.DataFrame(rows)
    for col in ('Quantity', 'Quantity_kg', 'Value', 'Percent'):
        df[col] = df[col].astype('Float64')
    for col in ('u', 'condition', 'Response', 'source_variable'):
        df[col] = df[col].astype('string')
    return df.set_index(['t', 'v', 'i', 'j', 'production_obs', 'use'])


class _Ethiopia:
    """What value_disposition reads off a Country, serving *cp* as crop_production."""
    name = 'Ethiopia'

    def __init__(self, cp):
        self._cp = cp

    def _unit_kg_factors(self):
        return {}

    def _valuation_geo(self, waves=None, rungs=None, table='food_expenditures'):
        return None

    def crop_production(self, waves=None):
        return self._cp


def _cp(n, price, *, obs='reported:s12:1:', start=0, hh='p'):
    rows = [dict(t='2013-14', i=f'{hh}{start + k}', v='A', plot_id='Farm-level', j='Avocado',
                 u='Kg', production_obs=f'{obs}{start + k}', Quantity=1.0, Quantity_sold=1.0,
                 Unit_sold='Kg', Value_sold=price, Derivation=S12_SALE) for k in range(n)]
    return pd.DataFrame(rows).set_index(
        ['i', 't', 'v', 'plot_id', 'j', 'u', 'production_obs'])


class TestAShareIsNoAmount:
    def test_a_share_is_a_use_of_its_own(self):
        assert not set(SHARE_USES) & set(cd.USES)
        assert is_share(['share_sold', 'sold', 'consumed', None]).tolist() == [
            True, False, False, False]
        # An amounts builder cannot emit one by mistake.
        with pytest.raises(cd.CropDispositionError, match='USES'):
            cd.use_rows(pd.DataFrame({'i': ['h']}),
                        cd.UseAnswers(use='share_sold', source_variable='x', quantity=[1.0]))

    def test_the_builder_gives_a_share_row_no_amount(self, mod):
        keys = pd.DataFrame({'t': '2013-14', 'i': ['a', 'b', 'c'], 'j': 'Teff',
                             'production_obs': ['o1', 'o2', 'o3']})
        like = cd.assemble(keys, [cd.UseAnswers(use='sold', source_variable='q',
                                                quantity=[1., 2., 3.], unit=['Kg'] * 3)],
                           mod['INDEX']).assign(
            percent_of=pd.array([None] * 3, dtype='string'),
            use_timing=pd.array(['realised'] * 3, dtype='string'))
        num = pd.DataFrame({'x': [60., np.nan, np.nan], 'y': [np.nan, 400., np.nan]})
        spec = dict(shares=dict(percent_of='production', use_timing='realised-or-planned',
                                uses=(('share_sold', 'x'), ('share_other', 'y'))))
        got = mod['_share_rows'](spec, num, keys, like)
        # The line that answers no box has no row; a box left blank is blank, not 0; an
        # answer above 100 is served as recorded.
        assert sorted(got.index.get_level_values('i').unique()) == ['a', 'b']
        assert got['Response'].value_counts().to_dict() == {'reported': 2, 'blank': 2}
        assert got['Percent'].dropna().tolist() == [60., 400.]
        assert got[AMOUNTS].isna().all(axis=None)
        assert (got['percent_of'] == 'production').all()
        assert (got['use_timing'] == 'realised-or-planned').all()
        assert got.dtypes.equals(like.dtypes) and list(got.columns) == list(like.columns)

    def test_a_share_is_neither_valued_nor_a_donor(self):
        """Even one that carries an amount it must not have: the use decides."""
        rows = ([_row(f's{k}', 'sold', 1.0, 'Kg', value=4.0) for k in range(12)]
                + [_row('h', 'consumed', 2.0, 'Kg')])
        shares = [_row('h', 'share_consumed', percent=50.0),
                  _row('h', 'share_sold', percent=50.0),
                  _row('x', 'share_consumed', 50.0, 'Kg', percent=50.0),
                  _row('y', 'share_sold', 1.0, 'Kg', value=9000.0, percent=50.0)]
        with _quiet():
            plain = V.value_disposition(_Ethiopia(_cp(1, 4.0)), _frame(rows))
            mixed = V.value_disposition(_Ethiopia(_cp(1, 4.0)), _frame(rows + shares[:3]))
            donor = V.value_disposition(_Ethiopia(_cp(1, 4.0)), _frame(rows + shares))
        for out in (mixed, donor):
            use = out.index.get_level_values('use')
            pd.testing.assert_frame_equal(out[~is_share(use)], plain, check_like=True)
        got = mixed[is_share(mixed.index.get_level_values('use'))]
        assert got['Value'].isna().all() and got['Quantity_kg'].isna().all()
        assert set(got['valuation_withheld']) == {'share_not_amount'}
        record = mixed.attrs[V.ATTRS_KEY]['Ethiopia']['waves']['2013-14']
        assert record['withheld']['share_not_amount'] == 3
        assert record['donors'] == plain.attrs[V.ATTRS_KEY]['Ethiopia']['waves'][
            '2013-14']['donors']

    def test_the_gross_output_check_leaves_shares_out(self):
        rows = [_row(f's{k}', 'sold', 2.0, 'Kg', value=8.0) for k in range(12)] + [
            _row('h', 'consumed', 2.0, 'Kg'), _row('h', 'sold', 1.0, 'Kg', value=4.0)]
        share = _row('h', 'share_consumed', percent=66.0)

        def check(rs):
            df = _frame(rs).assign(harvest_finished=True, harvest_recorded=False)
            country = _Ethiopia(None)
            country.name = 'Mali'
            with _quiet():
                return V.gross_output_check(V.value_disposition(country, df))
        pd.testing.assert_frame_equal(check(rows + [share]), check(rows))

    def test_site_q_never_judges_a_share(self):
        rows = [_row(f'h{k}', 'share_other', percent=10.0) for k in range(40)]
        df = _frame(rows + [_row('z', 'share_other', percent=400.0)])
        for column in ('Quantity', 'Quantity_kg', 'Value'):
            assert not np.asarray(qa.implausible_quantities(
                df, column, table='crop_disposition', tail='high')).any()
        assert 'Percent' not in qa._SCREENED_COLUMNS['crop_disposition']


    def test_site_q_judges_each_section_s_question_apart(self):
        """Section 12's amounts do not move the verdict on a section 11 row."""
        def rows(section, stem, n, scale):
            return [{**_row(f'{stem}{k}', 'consumed', scale, 'Kg',
                            obs=f'reported:{section}:1:1'), 'source_variable': stem}
                    for k in range(n)]
        s11 = rows('s11', 'q11', 40, 1.0) + [
            {**_row('big', 'consumed', 5000.0, 'Kg'), 'source_variable': 'q11'}]
        both = _frame(s11 + rows('s12', 'q12', 200, 900.0))

        def high(df):
            return np.asarray(qa.implausible_quantities(
                df, 'Quantity', table='crop_disposition', tail='high'))
        assert high(_frame(s11)).sum() == 1
        assert high(both)[:len(s11)].tolist() == high(_frame(s11)).tolist()
        assert not high(both)[len(s11):].any()


class TestEachSection12SaleDonatesOnce:
    def test_the_table_s_own_row_of_the_sale_does_not_donate(self):
        """Twelve section 12 sales at 4, served by both tables, and eleven of section 11
        at 10.  Counted once each the median is 4; were the section 12 sales counted
        twice, or not at all, the counts below would say so."""
        own = [_row(f'p{k}', 'sold', 1.0, 'Kg', value=4.0, obs=f'reported:s12:1:{k}')
               for k in range(12)]
        s11 = [_row(f'q{k}', 'sold', 1.0, 'Kg', value=10.0) for k in range(11)]
        use = [_row('h', 'consumed', 2.0, 'Kg')]
        with _quiet():
            without = V.value_disposition(_Ethiopia(_cp(12, 4.0)), _frame(s11 + use))
            out = V.value_disposition(_Ethiopia(_cp(12, 4.0)), _frame(own + s11 + use))
        kept = ~out.index.get_level_values('production_obs').str.startswith('reported:s12:')
        pd.testing.assert_frame_equal(out[kept], without, check_like=True)
        rec = out.attrs[V.ATTRS_KEY]['Ethiopia']
        assert rec['waves']['2013-14']['donors']['sales_priced'] == 11
        assert rec['extra_sale_donors']['waves']['2013-14']['sales_priced'] == 12
        assert rec['extra_sale_donors']['own_table_copies'] == {'2013-14': 12}
        # The copy keeps the value the survey recorded.
        assert (out[~kept]['ValuationSource'] == 'reported').all()


class TestSpec:
    def test_the_records_and_their_words(self, mod):
        assert tuple(mod['SECTION12']) == W123
        for section, waves in ((11, mod['WAVES']), (12, mod['SECTION12'])):
            for wave, spec in waves.items():
                shares = spec['shares']
                uses = [use for use, _ in shares['uses']]
                assert shares['percent_of'] == ('stock' if wave in W45 else 'production')
                assert shares['use_timing'] == {'2011-12': 'realised', '2013-14':
                                            'realised-or-planned', '2015-16':
                                            'realised-or-planned'}.get(wave, 'planned')
                assert set(uses) == (set(SHARE_USES) if wave in W123 else
                                     {'share_sold', 'share_consumed', 'share_paid_in_kind',
                                      'share_other'})
                assert len({col for _, col in shares['uses']}) == len(uses)

    def test_the_uses_worded_was_or_will_be(self, mod):
        """W2 and W3 Q10, Q10a, Q11 and Q12 ("was (or will be)"), and section 12's Q10a;
        seed "was saved", a loss "was lost", a sale "was sold" (the held forms)."""
        both = {(s, w): {u['use'] for u in spec['uses'] if u['use_timing'] != 'realised'}
                for s, waves in ((11, mod['WAVES']), (12, mod['SECTION12']))
                for w, spec in waves.items()}
        four = {'consumed', 'given', 'input_repayment', 'animal_feed'}
        assert both == {(11, '2011-12'): set(), (11, '2013-14'): four, (11, '2015-16'): four,
                        (11, '2018-19'): set(), (11, '2021-22'): set(),
                        (12, '2011-12'): set(), (12, '2013-14'): {'consumed'},
                        (12, '2015-16'): {'consumed'}}

    def test_the_wave_block_names_both_files(self, mod):
        """So the wave's cache hash covers section 12 (``_collect_file_paths_from_block``)."""
        from lsms_library.local_tools import _collect_file_paths_from_block
        for wave in mod['WAVES']:
            info = yaml.safe_load((ETH / wave / '_' / 'data_info.yml').read_text('utf-8'))
            want = {spec[wave]['file'] for spec in (mod['WAVES'], mod['SECTION12'])
                    if wave in spec}
            assert set(_collect_file_paths_from_block(info['crop_disposition'])) == want

    def test_the_loss_in_tenths(self, mod):
        got = mod['derive_loss_tenths']([0, 2.5, 10, None])
        assert got[:3].tolist() == [0, 25, 100] and np.isnan(got[3])


# ---------------------------------------------------------------------------
# the released files
# ---------------------------------------------------------------------------

def _source(mod, wave, section, labelled=False):
    from lsms_library.local_tools import get_dataframe
    spec = mod['SECTIONS'][section][0][wave]
    return _held(lambda: get_dataframe(str(ETH / wave / 'Data' / spec['file']),
                                       convert_categoricals=labelled))


@pytest.mark.requires_s3
@pytest.mark.parametrize('wave, section', [(w, 11) for w in W123 + W45] + [(w, 12) for w in W123])
def test_each_box_is_the_use_its_label_names(mod, wave, section):
    """The boxes move between waves and sections (Q22 b is seed in W1, wages in W2)."""
    from pandas.io.stata import StataReader
    from lsms_library.data_access import get_data_file
    spec = mod['SECTIONS'][section][0][wave]
    path = _held(lambda: get_data_file(str(ETH / wave / 'Data' / spec['file'])))
    with StataReader(path) as reader:
        labels = reader.variable_labels()
    for use, col in spec['shares']['uses']:
        text = labels[col].lower().split('used for')[-1].split('will use for')[-1]
        words = LABEL[use] if isinstance(LABEL[use], tuple) else (LABEL[use],)
        assert any(w in text for w in words), (wave, section, use)
        others = [w for u, ws in LABEL.items() if u != use
                  for w in (ws if isinstance(ws, tuple) else (ws,))]
        assert not any(w in text for w in others), (wave, section, use)


@pytest.fixture(scope='module')
def country():
    import lsms_library as ll
    return ll.Country('Ethiopia')


@pytest.fixture(scope='module')
def served(country):
    return _held(country.crop_disposition)


@pytest.fixture(scope='module')
def flat(served):
    out = served.reset_index()
    return out.assign(section=np.where(out['production_obs'].str.startswith('reported:s12:'),
                                       12, 11), share=is_share(out['use']))


#: Lines answering some box of the proportion question, by (wave, section).
SHARE_LINES = {('2011-12', 11): 8600, ('2013-14', 11): 9400, ('2015-16', 11): 8167,
               ('2018-19', 11): 5177, ('2021-22', 11): 2669, ('2011-12', 12): 866,
               ('2013-14', 12): 7365, ('2015-16', 12): 7335}


@pytest.mark.requires_s3
class TestServed:
    def test_the_index_is_unchanged_and_unique(self, served):
        assert set(served.index.names) == {'i', 't', 'v', 'j', 'production_obs', 'use'}
        assert served.index.is_unique

    def test_share_rows_hold_a_percent_and_no_amount(self, flat):
        share = flat[flat['share']]
        assert int(share[AMOUNTS].notna().sum().sum()) == 0
        assert (share['Percent'].notna() == share['Response'].eq('reported')).all()
        assert set(share['Response']) == {'reported', 'blank'}
        lines = share.drop_duplicates(['t', 'i', 'j', 'production_obs']) \
            .groupby(['t', 'section']).size()
        assert {(str(t), int(s)): int(n) for (t, s), n in lines.items()} == SHARE_LINES
        boxes = share.groupby(['t', 'section'])['use'].nunique()
        assert {int(boxes[k]) for k in boxes.index if k[0] in W123} == {6}
        assert {int(boxes[k]) for k in boxes.index if k[0] in W45} == {4}

    def test_a_crop_in_both_sections_is_served_in_both(self, flat):
        """Two of 2013-14's crops are on two section 12 lines each."""
        lines = flat.drop_duplicates(['t', 'i', 'production_obs'])
        crop = lines['production_obs'].str.split(':').str[2:4].str.join(':')
        key = pd.Series(list(zip(lines['t'], lines['i'], crop)), index=lines.index)
        both = set(key[lines['section'].eq(11)]) & set(key[lines['section'].eq(12)])
        got = {w: (sum(k[0] == w for k in both),
                   int((key.isin(both) & lines['t'].eq(w) & lines['section'].eq(12)).sum()))
               for w in W123}
        assert got == {'2011-12': (0, 0), '2013-14': (62, 64), '2015-16': (40, 40)}

    def test_shares_of_a_stock_the_line_does_not_report(self, flat):
        """Served as recorded, and counted in the notes: (lines, with a share above 0)."""
        line = ['t', 'i', 'j', 'production_obs']
        stock = flat[flat['t'].isin(W45)]
        kept = stock[stock['use'].eq('stored')].set_index(line)
        none = kept.index[(kept['Response'].eq('gate-no') | kept['Quantity'].eq(0)).fillna(False)]
        top = stock[stock['share']].groupby(line)['Percent'].max()
        top = top[top.index.isin(none)]
        got = {w: (int((top.index.get_level_values('t') == w).sum()),
                   int((top[top.index.get_level_values('t') == w] > 0).sum())) for w in W45}
        assert got == {'2018-19': (23, 23), '2021-22': (37, 36)}

    def test_a_sum_over_a_use_has_no_share_in_it(self, flat):
        """Any sum of any amount column, by any use, is the sum without the shares."""
        for column in ('Quantity', 'Quantity_kg', 'Quantity_g', 'Value'):
            every = flat.groupby(['t', 'use'])[column].sum(min_count=1)
            none = flat[~flat['share']].groupby(['t', 'use'])[column].sum(min_count=1)
            assert every[every.notna()].equals(none[none.notna()]), column

    def test_percent_percent_of_and_use_timing_go_together(self, flat):
        assert (flat['percent_of'].notna() == (flat['Percent'].notna() | flat['share'])).all()
        assert set(flat['percent_of'].dropna()) == set(PERCENT_OF)
        stock = flat['percent_of'].eq('stock').fillna(False).to_numpy(dtype=bool)
        assert set(flat.loc[stock, 't']) == set(W45) and flat.loc[stock, 'share'].all()
        assert flat['use_timing'].notna().all() and set(flat['use_timing']) == set(USE_TIMINGS)
        both = flat[flat['use_timing'].eq('realised-or-planned')]
        assert set(both['t']) == {'2013-14', '2015-16'}
        assert set(both.loc[~both['share'], 'use']) == {'consumed', 'given',
                                                        'input_repayment', 'animal_feed'}
        assert set(flat.loc[flat['use_timing'].eq('planned'), 'use']) <= set(SHARE_USES)
        # One timing per use, wave and section: it is the question's, not the answer's.
        assert (flat.groupby(['t', 'section', 'use'])['use_timing'].nunique() == 1).all()

    def test_every_share_is_the_file_s_answer(self, mod, flat):
        for (wave, section) in SHARE_LINES:
            raw = _source(mod, wave, section)
            mine = flat[flat['t'].eq(wave) & flat['section'].eq(section)]
            for use, col in mod['SECTIONS'][section][0][wave]['shares']['uses']:
                want = np.sort(pd.to_numeric(raw[col], errors='coerce').dropna().to_numpy(float))
                got = np.sort(mine.loc[mine['use'].eq(use), 'Percent'].dropna().to_numpy(float))
                assert len(got) == len(want) and np.array_equal(got, want), (wave, section, use)

    def test_section_12_is_the_file_s_amounts(self, mod, flat):
        for wave in W123:
            raw = _source(mod, wave, 12)
            mine = flat[flat['t'].eq(wave) & flat['section'].eq(12)]
            assert set(mine.loc[~mine['share'], 'use']) == {'sold', 'lost', 'stored'} | (
                set() if wave == '2011-12' else {'consumed'})
            for use, col, served_as in (
                    ('sold', 'ph_s12q07', 'Quantity'), ('sold', 'ph_s12q08', 'Value'),
                    ('consumed', 'ph_s12q10a_1', 'Quantity'), ('lost', 'ph_s12q12', 'Percent'),
                    ('stored', 'ph_s12q15a' if wave == '2015-16' else 'ph_s12q15', 'Quantity')):
                if col not in raw:
                    assert (wave, use) == ('2011-12', 'consumed')
                    continue
                want = pd.to_numeric(raw[col], errors='coerce').fillna(0).sum()
                want *= 10 if (wave, use) == ('2011-12', 'lost') else 1
                got = mine.loc[mine['use'].eq(use), served_as].fillna(0).sum()
                assert np.isclose(float(got), float(want)), (wave, use, served_as)
            lost = mine[mine['use'].eq('lost') & mine['Percent'].notna()]
            assert lost['Quantity'].isna().all() and lost['Percent'].max() <= 100

    def test_kurbet_amounts_retain_their_recorded_kilograms(self, mod, flat):
        """GH #2254. Check every recorded unit 6 against its own W2 line."""
        from lsms_library.local_tools import format_id

        kurbet = flat['u'].eq('Kurbet').fillna(False)
        native = flat['u_native'].str.contains('kurbet', case=False, na=False)
        assert (kurbet == native).all()
        rows = flat[kurbet]
        assert len(rows) == 176 and set(rows['t']) == {'2013-14'}
        assert set(rows['u_source']) == {'recorded'}
        assert set(rows['use_timing']) == {'realised-or-planned'}
        for section, stem, use, count in [(11, 'ph_s11q10', 'given', 1),
                                          (12, 'ph_s12q10a', 'consumed', 175)]:
            raw = _source(mod, '2013-14', section)
            # Keep the position among repeats in the full file, before
            # selecting code 6. A holder can list the same crop twice.
            group = raw.groupby(['household_id2', 'holder_id', 'crop_code'], dropna=False)
            obs = (f'reported:s{section}:' + raw['holder_id'].map(format_id) + ':'
                   + raw['crop_code'].map(format_id))
            repeat = group['holder_id'].transform('size').gt(1)
            obs = obs.where(~repeat, obs + ':#' + (group.cumcount() + 1).astype('string'))
            qty, kg = stem + '_1', stem + '_3'
            selected = raw[stem + '_2'].eq(6)
            assert int(repeat[selected].sum()) == (2 if section == 12 else 0)
            source = raw.assign(production_obs=obs).loc[selected, ['production_obs', qty, kg]]
            mine = rows[rows['section'].eq(section) & rows['use'].eq(use)]
            matched = mine.merge(source, on='production_obs', validate='one_to_one')
            assert len(source) == len(matched) == len(mine) == count
            for served, recorded in [('Quantity', qty), ('Quantity_kg', kg)]:
                assert matched[served].gt(0).all()
                np.testing.assert_array_equal(matched[served].to_numpy(float),
                                              matched[recorded].to_numpy(float))

    def test_section_12_keys_and_their_inputs(self, country, flat):
        key = flat['Derivation'].astype('string').fillna('')
        on = key.str.contains(PERIOD_KEY, regex=False)
        answered = flat[['Quantity', 'Value', 'Percent']].notna().any(axis=1)
        want = flat['section'].eq(12) & answered & flat['use'].ne('consumed')
        assert (on == want).all()
        tenths = key.str.contains(TENTHS_KEY, regex=False)
        assert (tenths == (flat['section'].eq(12) & flat['t'].eq('2011-12')
                           & flat['use'].eq('lost') & flat['Percent'].notna())).all()
        rec = ['t', 'i', 'j', 'production_obs']
        for name, mask, waves in ((PERIOD_KEY, on, W123), (TENTHS_KEY, tenths, W123[:1])):
            mine = set(map(tuple, flat.loc[mask, rec].astype(str).to_numpy()))
            got = set()
            for wave in waves:
                inputs = _held(lambda: country.derivation_inputs(name, wave=wave))
                assert inputs.index.is_unique
                got |= set(map(tuple, inputs.reset_index()[rec].astype(str).to_numpy()))
            assert (len(got - mine), len(mine - got)) == (0, 0), name

    def test_section_12_sales_are_crop_production_s(self, country, flat):
        """The same answers in two tables, never to be added: by wave, how many
        section 12 sales with an amount of Birr each serves."""
        cp = _held(country.crop_production).reset_index()
        keyed = cp['Derivation'].astype('string').fillna('').str.contains(S12_SALE, regex=False)
        theirs = cp[keyed & cp['Value_sold'].gt(0).fillna(False)]
        mine = flat[flat['section'].eq(12) & flat['use'].eq('sold')
                    & flat['Value'].gt(0).fillna(False)]
        got = {w: (int(mine['t'].eq(w).sum()), int(theirs['t'].eq(w).sum())) for w in W123}
        assert got == SECTION12_SALES

    def test_shares_and_section_12_move_no_valued_row(self, country, served):
        """The proof on the released files: value the frame whole, without the shares, and
        with section 11's amounts alone; each amount has the same Value, kilograms and
        source every time."""
        use = served.index.get_level_values('use')
        s12 = served.index.get_level_values('production_obs').str.startswith('reported:s12:')
        columns = ['Quantity', 'Quantity_kg', 'Value', 'KgSource', 'ValuationSource',
                   'valuation_level', 'valuation_withheld']

        def valued(frame):
            frame = frame.copy()
            frame.attrs = dict(served.attrs)
            return _held(lambda: V.value_disposition(country, frame))
        whole = valued(served)
        kurbet = whole[whole['u'].eq('Kurbet')]
        assert len(kurbet) == 176 and set(kurbet['KgSource']) == {'survey_kg'}
        np.testing.assert_array_equal(kurbet['Quantity_kg'].to_numpy(float),
                                      served.loc[kurbet.index, 'Quantity_kg'].to_numpy(float))
        no_share = valued(served[~is_share(use)])
        assert whole.loc[no_share.index, columns].equals(no_share[columns])
        share = whole[is_share(whole.index.get_level_values('use'))]
        assert int(share[['Quantity', 'Quantity_kg', 'Value']].notna().sum().sum()) == 0
        assert set(share['valuation_withheld']) == {'share_not_amount'}
        alone = valued(served[~is_share(use) & ~s12])
        assert whole.loc[alone.index, columns].equals(alone[columns])
        record = [x.attrs[V.ATTRS_KEY]['Ethiopia'] for x in (whole, no_share)]
        assert record[0]['extra_sale_donors']['own_table_copies'] == {
            '2011-12': 1940, '2013-14': 2713, '2015-16': 2627}
        for wave, mine in record[0]['waves'].items():
            assert mine['donors'] == record[1]['waves'][wave]['donors']
            assert mine['value'] == record[1]['waves'][wave]['value']


#: Section 12 sales with an amount of Birr, by wave: (this table, crop_production's keyed rows).  The
#: rest are on lines crop_production attaches nowhere (a crop listed twice by a holder,
#: or in section 11 too).
SECTION12_SALES = {'2011-12': (1967, 1967), '2013-14': (2725, 2598), '2015-16': (2627, 2608)}
