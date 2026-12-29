"""Uganda in ``crop_disposition`` (issue 2108; rulings @ligon 2026-12-21).

The uses of a harvest sit on the AGSEC5 record ``crop_production`` serves, so a use must
carry that record's keys, its unit and condition, and the same sale.  Blank is not zero,
an unexplained code is not an amount, and a loss is a percentage.  The first half needs no
microdata; ``TestServed`` builds both tables.
"""
from pathlib import Path

import numpy as np
import pandas as pd
import pytest

import lsms_library.crop_disposition as cd
from lsms_library import crop_disposition_uses as U
from lsms_library import crop_valuation as V
from lsms_library.countries.Uganda._ import uganda as ug
from lsms_library.paths import countries_root
from lsms_library.yaml_utils import load_yaml
from tests.released_data import names_no_household, same_numbers
from tests.served_data import held

WAVES = ['2009-10', '2010-11', '2011-12', '2013-14', '2015-16', '2018-19', '2019-20']
RECORD = ['t', 'i', 'plot_id', 'j', 'season', 'production_obs']


# ---------------------------------------------------------------------------
# Config
# ---------------------------------------------------------------------------

def test_every_wave_names_both_files_and_its_questions():
    assert sorted(ug.CROP_USES) == WAVES
    for wave in WAVES:
        path = Path(countries_root(), 'Uganda', wave, '_')
        files = load_yaml(path / 'data_info.yml')['crop_disposition']['file']
        named = sorted((path / f).resolve() for f in files)
        assert named == sorted(p.resolve() for p in ug._agsec5_paths(wave).values())


def test_the_uses_record_is_the_builders_spec():
    """Visit A is the record's top level, visit B its ``also`` section.  2018-19 A lists
    the six uses its form asks and its file does not carry."""
    records = U.uses_records('Uganda')
    assert sorted(records) == WAVES
    for wave, rec in records.items():
        assert len(rec['also']) == 1, wave
        for season, section in zip('AB', (rec, rec['also'][0])):
            spec = ug.CROP_USES[wave][season]
            questions = {'sold': spec['sold'], **spec['uses']}
            assert {u: section['questions'][u] for u in section['shipped']} == questions
            missing = section['asked_not_shipped']
            if (wave, season) == ('2018-19', 'A'):
                assert set(missing) == {'consumed', 'stored', 'seed', 'lost', 'animal_feed',
                                        'processed_for_sale'}
            else:
                assert missing == [], (wave, season)
            assert section['gates'] == {}, 'the UNPS form gates no use'
    assert 'above 100' in records['2009-10']['note']


def test_the_stored_and_feed_questions_move():
    q = {(w, s): ug.CROP_USES[w][s]['uses'] for w in WAVES for s in 'AB'}
    for (w, s), uses in q.items():
        if (w, s) == ('2018-19', 'A'):
            assert uses == {'given': 's5aq12'}
            continue
        assert uses['stored'].endswith('22' if w in ('2009-10', '2010-11') else '21')
    odd = {k for k, uses in q.items() if uses.get('animal_feed', '').endswith('114b')}
    assert odd == {('2011-12', 'A'), ('2015-16', 'A'), ('2015-16', 'B')}


def test_the_new_columns_use_the_shared_names():
    """``percent_of`` and ``use_timing`` mean what they mean on Ethiopia's rows."""
    assert U.PERCENT_OF_PRODUCTION == 'production'
    given = {w: ug._use_timing(w, 'given') for w in WAVES}
    stated = {w: x for w, x in given.items() if not pd.isna(x)}     # a manual is held
    assert stated == dict.fromkeys(['2010-11', '2011-12', '2019-20'], U.TIMING_BOTH)
    assert {ug._use_timing(w, x) for w in WAVES for x in cd.USES if x != 'given'} \
        == {U.TIMING_REALISED}
    with pytest.raises(ug.CropColmapError):
        ug._use_timing('2023-24', 'given')


def test_the_valuation_entries_name_every_country_with_the_table():
    from lsms_library.derivations import framework_records
    countries = Path(countries_root())
    declaring = {p.parts[-3] for p in countries.glob('*/_/data_scheme.yml')
                 if '\n  crop_disposition:' in p.read_text()}
    assert 'Uganda' in declaring
    for key in V.DERIVATION_KEYS.values():
        assert set(framework_records()[key]['countries']) == declaring, key


def test_gross_output_is_not_built_for_uganda():
    frame = pd.DataFrame({'t': ['2009-10'], 'i': ['h'], 'j': ['Maize'], 'use': ['consumed'],
                          'country': ['Uganda'], 'Response': ['reported'], 'Quantity': [1.0],
                          'Quantity_kg': [np.nan], 'Value': [np.nan], 'u': ['Kg'],
                          'KgSource': ['none'], 'ValuationSource': ['none']})
    with pytest.warns(V.GrossOutputNotBuiltWarning, match='Uganda.*uses_overlap') as said:
        out = V.gross_output_check(frame)
    assert 'reports' not in str(said[0].message)
    record = out.attrs[V.GROSS_OUTPUT_NOT_BUILT_KEY]['Uganda']
    assert len(out) == 0 and record['rows'] == 1 and record['waves_reported'] == []


# ---------------------------------------------------------------------------
# The builder, on invented records
# ---------------------------------------------------------------------------

def _visit(letter, stored, n, **answers):
    """An AGSEC5 file of ``n`` records on one plot each, every answer blank."""
    p = f'a5{letter}q'
    cols = {'HHID': [f'H{k}' for k in range(n)], 'prcid': 1, 'pltid': 1, 'cropID': 130}
    df = pd.DataFrame(cols, index=range(n))
    for q in ('6a', '6b', '6c', '7a', '7b', '7c', '8', '12', '13', '14a', '14b', '15', '16',
              str(stored)):
        df[p + q] = np.nan
    for name, values in answers.items():
        df[p + name[1:] if name.startswith('q') else name] = values
    return df


def _build(df5a=None, df5b=None, t='2010-11'):
    out = ug.crop_disposition_for_wave(
        t, df5a, df5b, ug.CROP_COLMAPS[t], ug.CROP_USES[t],
        source_refs={'A': 'dvc:invented-a:1', 'B': 'dvc:invented-b:1'})
    return out.reset_index()


def _cell(out, i, use):
    row = out[out['i'].eq(i) & out['use'].eq(use)]
    assert len(row) == 1
    return row.iloc[0]


def test_blank_zero_and_the_unexplained_code_stay_apart():
    out = _build(_visit('a', 22, 4, q6a=[5, 5, 5, np.nan], q6b=20, q6c=[1, 1, 1, np.nan],
                        q13=[0, np.nan, 2, np.nan], q12=[1, 1, 1, np.nan],
                        q15=[0, np.nan, 3, 99999]))
    assert _cell(out, 'H0', 'seed')[['Quantity', 'Response']].tolist() == [0, 'reported']
    blank = _cell(out, 'H1', 'seed')
    assert pd.isna(blank['Quantity']) and blank['Response'] == 'blank' and pd.isna(blank['u'])
    coded = _cell(out, 'H3', 'seed')
    assert pd.isna(coded['Quantity']) and coded['Response'] == 'coded'
    assert _cell(out, 'H2', 'seed')['Quantity'] == 3


def test_the_code_is_an_amount_everywhere_else():
    """99999 is unexplained in ONE file; the rule must not reach another question."""
    out = _build(_visit('a', 22, 1, q13=99999), _visit('b', 22, 1, q15=99999))
    assert out.loc[out['use'].isin(['consumed', 'seed']) & out['Quantity'].eq(99999), 'use'] \
        .tolist() == ['consumed', 'seed']
    assert not out['Response'].eq('coded').any()


def test_a_record_with_no_answer_has_no_row():
    out = _build(_visit('a', 22, 2, q6a=5, q6c=1, q13=[np.nan, 1]))
    assert set(out['i']) == {'H1'} and len(out) == 8


def test_a_use_takes_the_harvest_unit_and_the_sale_keeps_its_own():
    out = _build(_visit('a', 22, 2, q6a=5, q6b=[20, np.nan], q6c=[10, np.nan], q7a=1, q7b=45,
                        q7c=1, q8=700, q13=2))
    use, sale = _cell(out, 'H0', 'consumed'), _cell(out, 'H0', 'sold')
    units, states = ug._harvest_unit_map(), ug._harvest_condition_map()
    assert (use['u'], use['u_source'], use['condition']) == (units[10], 'harvest-record',
                                                              states[20])
    assert (sale['u'], sale['u_source'], sale['condition']) == (units[1], 'recorded', states[45])
    assert sale['Value'] == 700 and pd.isna(use['Value'])
    none = _cell(out, 'H1', 'consumed')            # no harvest unit: NA, not 'Unknown'
    assert none[['u', 'u_native', 'u_source', 'condition']].isna().all()


def test_a_loss_is_a_percentage_kept_above_100():
    out = _build(_visit('a', 22, 2, q6a=5, q6c=1, q16=[320, np.nan], q13=1))
    loss = _cell(out, 'H0', 'lost')
    assert loss['Percent'] == 320 and loss['percent_of'] == 'production'
    assert loss['Response'] == 'reported' and pd.isna(loss['Quantity']) and pd.isna(loss['u'])
    assert pd.isna(_cell(out, 'H1', 'lost')['percent_of'])


def test_a_sale_with_a_value_and_no_quantity():
    out = _build(_visit('a', 22, 1, q8=5000, q13=1))
    sale = _cell(out, 'H0', 'sold')
    assert sale['Response'] == 'blank' and pd.isna(sale['Quantity']) and sale['Value'] == 5000


def test_an_unknown_crop_is_served_and_named():
    out = _build(_visit('a', 22, 2, q13=1, cropID=[np.nan, 130]))
    assert out.groupby('i')['j'].first().to_dict()['H0'] == 'unknown_crop'


def test_a_repeated_identity_takes_crop_productions_row_suffix():
    """2019-20 names a record by condition slot; two crop codes that share a label then
    repeat, because this table has no ``u`` / ``condition`` level."""
    codes = [c for c, label in ug._crop_label_map().items() if label == 'Coffee'][:2]
    cols = {'hhid': 'H', 'parcelID': 1, 'pltid': 1, 'cropID': [*codes, 130]}
    df = pd.DataFrame(cols)
    for slot in (1, 2):
        for q in ('06a', '06b', '06c', '07a', '07b', '07c', '08', '12', '13', '14a', '14b',
                  '15', '16', '21'):
            df[f's5bq{q}_{slot}'] = np.nan
    df['s5bq13_1'] = [1.0, 2.0, 3.0]
    out = _build(df5b=df, t='2019-20')
    obs = out[out['use'].eq('consumed')].set_index('Quantity')['production_obs']
    assert obs[1] == 'slot:1/row:dvc:invented-b:1:0' and obs[2] == 'slot:1/row:dvc:invented-b:1:1'
    assert obs[3] == 'slot:1'


def test_the_2015_16_sale_correction_is_one_function():
    a, b = pd.DataFrame({'a5aq8': [850.0]}), pd.DataFrame({'a5bq8': [1000.0]})
    x, y = ug.restore_sale_value_2015_16(a, b)
    assert x['a5aq8'].tolist() == [85000] and y['a5bq8'].tolist() == [100000]
    assert a['a5aq8'].tolist() == [850]             # the caller's frame is left alone
    with pytest.raises(AssertionError, match='829'):
        ug.restore_sale_value_2015_16(x, b)          # already in shillings: refuse


# ---------------------------------------------------------------------------
# Served
# ---------------------------------------------------------------------------

RECORDS = {'2009-10': 20519, '2010-11': 20541, '2011-12': 19525, '2013-14': 17290,
           '2015-16': 19649, '2018-19': 15622, '2019-20': 17034}
#: Answers above zero per use, counted from the raw AGSEC5A / AGSEC5B columns by a script
#: that does not read ``CROP_USES``.  They hold the builder and the uses record to the
#: data: two uses swapped in both files change them.
POSITIVE = pd.DataFrame(
    [[7089, 5039, 16705, 372, 34, 3750, 761, 1914],
     [6935, 4877, 16880, 567, 51, 3303, 188, 1720],
     [6825, 4795, 16559, 384, 59, 3715, 357, 1542],
     [6462, 4878, 14586, 180, 38, 3115, 419, 1999],
     [6896, 4443, 16992, 137, 66, 3493, 288, 2255],
     [6053, 3440, 7069, 81, 22, 1616, 31, 1434],
     [6677, 3360, 13936, 160, 46, 2895, 49, 1673]],
    index=WAVES, columns=['sold', 'given', 'consumed', 'processed_for_sale', 'animal_feed',
                          'seed', 'lost', 'stored'])
#: Answering records crop_production has no row for: (a crop the table knows, none).
UNLINKED = {('2009-10', 'A'): (27, 8), ('2009-10', 'B'): (19, 4), ('2010-11', 'A'): (185, 0),
            ('2011-12', 'B'): (1, 0), ('2013-14', 'A'): (0, 6), ('2013-14', 'B'): (0, 8),
            ('2015-16', 'A'): (0, 2), ('2015-16', 'B'): (0, 8)}


def _keys(frame):
    return pd.MultiIndex.from_frame(frame[RECORD].astype(str))


@pytest.mark.requires_s3
class TestServed:

    @pytest.fixture(scope='class')
    def served(self):
        import lsms_library as ll
        c = ll.Country('Uganda')
        with held('Uganda crop_disposition'):
            uses = c.crop_disposition()
        flat = uses.reset_index()
        # The suffix of the six repeated records is this table's only.
        suffixed = flat['production_obs'].str.match(r'slot:\d+/row:').fillna(False)
        flat['suffixed'] = suffixed.to_numpy(dtype=bool)
        harvest = c.crop_production().reset_index()
        return flat, harvest

    def test_records_and_rows(self, served):
        flat, _ = served
        records = flat.drop_duplicates(RECORD)
        assert records.groupby('t').size().to_dict() == RECORDS
        assert len(flat) == 998546 and not flat.duplicated([*RECORD, 'use']).any()
        per = flat.groupby(['t', 'season'])['use'].nunique()
        assert per[per.ne(8)].to_dict() == {('2018-19', 'A'): 2}

    def test_each_use_is_its_own_question(self, served):
        flat, _ = served
        above = flat[(flat['Quantity'].gt(0) | flat['Percent'].gt(0)).fillna(False)]
        got = above.astype({'use': str}).groupby(['t', 'use']).size().unstack()
        assert got.loc[WAVES, POSITIVE.columns].to_numpy().tolist() == POSITIVE.to_numpy().tolist()

    def test_each_record_is_one_of_crop_productions_or_counted(self, served):
        flat, harvest = served
        records = flat[~flat['suffixed']].drop_duplicates(RECORD)
        there = _keys(harvest)
        assert not there[there.isin(_keys(records))].has_duplicates       # one to one
        left = records[~_keys(records).isin(there)]
        known = left['j'].ne('unknown_crop')
        got = {k: (int(known[g].sum()), int((~known[g]).sum()))
               for k, g in left.groupby(['t', 'season']).groups.items()}
        assert got == UNLINKED
        six = flat[flat['suffixed'] & flat['use'].eq('consumed')]
        assert len(six) == 6 and set(six['j']) == {'Coffee'} and set(six['t']) == {'2019-20'}
        bare = six.assign(production_obs=six['production_obs'].str.split('/row:').str[0])
        both = bare.assign(condition=bare['condition'].fillna('unknown_condition'),
                           u=bare['u'].fillna('Unknown'))
        # There they are told apart by unit and state, which are levels there.
        assert len(both.merge(harvest, on=[*RECORD, 'u', 'condition'])) == 6

    def test_the_sale_is_crop_productions(self, served):
        flat, harvest = served
        sold = flat[flat['use'].eq('sold') & ~flat['suffixed']]
        m = sold.merge(harvest, on=RECORD, suffixes=('', '_cp'))
        assert len(m) == len(sold) - sum(map(sum, UNLINKED.values()))
        for here, there in (('Quantity', 'Quantity_sold'), ('Value', 'Value_sold'),
                            ('u', 'Unit_sold'), ('condition', 'Condition_sold')):
            a, b = m[here], m[there]
            assert (a.isna() == b.isna()).all(), here
            assert (a.dropna() == b.dropna()).all(), here
        # ... and no sale of crop_production is missing here.
        sales = harvest[harvest['Quantity_sold'].notna() & harvest['t'].isin(WAVES)]
        assert (~_keys(sales).isin(_keys(sold))).sum() == 6

    def test_a_use_has_the_harvest_unit_and_state(self, served):
        flat, harvest = served
        uses = flat[~flat['use'].isin(['sold', 'lost']) & flat['Response'].eq('reported')
                    & ~flat['suffixed']]
        m = uses.merge(harvest, on=RECORD, suffixes=('', '_cp'))
        assert (m['u'].fillna('Unknown') == m['u_cp']).all()
        assert (m['condition'].fillna('unknown_condition') == m['condition_cp']).all()
        assert (m['u_source'].notna() == m['u'].notna() | m['u_native'].notna()).all()
        assert set(m['u_source'].dropna()) == {'harvest-record'}
        first = uses[uses['t'].eq('2018-19') & uses['season'].eq('A')]
        assert len(first) == 7148 and first['u'].isna().all()

    def test_no_amount_where_none_is_known(self, served):
        flat, _ = served
        silent = flat['Response'].isin(['blank', 'coded'])
        assert flat.loc[silent, 'Quantity'].isna().all()
        assert set(flat['Response']) == {'reported', 'blank', 'coded'}
        coded = flat[flat['Response'].eq('coded')]
        assert coded.groupby(['t', 'season', 'use']).size().to_dict() \
            == {('2010-11', 'A', 'seed'): 28}
        value_only = flat[flat['use'].eq('sold') & flat['Response'].eq('blank')
                          & flat['Value'].gt(0).fillna(False)]
        assert value_only.groupby(['t', 'season']).size().to_dict() == {
            ('2009-10', 'A'): 1, ('2009-10', 'B'): 3, ('2010-11', 'A'): 5,
            ('2013-14', 'B'): 29, ('2015-16', 'B'): 12}

    def test_losses(self, served):
        flat, _ = served
        lost = flat['use'].eq('lost')
        assert flat.loc[~lost, 'Percent'].isna().all() and flat.loc[lost, 'Quantity'].isna().all()
        assert (flat['percent_of'].notna() == flat['Percent'].notna()).all()
        over = flat[flat['Percent'].gt(100).fillna(False)]
        assert over.groupby(['t', 'season']).size().to_dict() == {('2009-10', 'B'): 33}
        assert over['Percent'].max() == 320

    @names_no_household
    def test_loss_notes_match_released_q16_and_served_percent(self, served):
        """Read Q16 independently of CROP_USES, including both wide condition slots."""
        from lsms_library.local_tools import get_dataframe

        flat, _ = served
        records = flat.attrs[U.ATTRS_KEY]['Uganda']
        assert '33 visit B answers to a5bq16' in records['2009-10']['note']
        lost = flat[flat['use'].eq('lost')]
        total = 0
        for wave in WAVES:
            counts = []
            for visit, path in sorted(ug._agsec5_paths(wave).items()):
                raw = get_dataframe(path, convert_categoricals=False, missing_codes=False)
                fields = set(raw.filter(regex=r'^[as]5[ab]q16(?:_.*)?$').columns)
                rows = lost[lost['t'].eq(wave) & lost['season'].eq(visit)]
                if (wave, visit) == ('2018-19', 'A'):
                    absent = rows.empty
                    assert not fields and absent
                    continue
                if wave in ('2018-19', '2019-20'):
                    ordinary = [f's5{visit.lower()}q16_{slot}' for slot in (1, 2)]
                else:
                    ordinary = [f'a5{visit.lower()}q16']
                # The 2019-20 DDI labels _11 and _21 as 5A1 PART follow-ups.
                # GH #647 keeps them separate from the two ordinary conditions.
                part = {}
                if (wave, visit) == ('2019-20', 'A'):
                    part = {'s5aq16_11': 94, 's5aq16_21': 3}
                assert fields == set(ordinary) | set(part), (wave, visit)
                for column, n in part.items():
                    answers = raw[column].dropna()
                    assert (answers.size, answers.eq(0).sum()) == (n, n)
                q16 = raw[ordinary]
                source = pd.concat([q16[name].dropna() for name in ordinary]).sort_values()
                reported = rows.loc[rows['Response'].eq('reported'), 'Percent'].sort_values()
                agrees = same_numbers(source, reported)
                assert agrees, (wave, visit)
                raw_count = int((q16.gt(0) & q16.le(1)).sum().sum())
                low = rows['Percent'].gt(0) & rows['Percent'].le(1)
                assert low.sum() == raw_count, (wave, visit)
                all_reported = rows.loc[low, 'Response'].eq('reported').all()
                assert all_reported
                total += raw_count
                counts.append(f'{raw_count} in visit {visit}')
            statement = ' and '.join(counts)
            assert f'Q16 (lost) answers in (0, 1] was {statement}.' in records[wave]['note']
        assert total == 250

    def test_uses_beside_no_harvest_quantity(self, served):
        """The count the ruling asks for: a positive use, and Q6 blank or 0."""
        flat, harvest = served
        use = flat['use'].ne('sold') & (flat['Quantity'].gt(0).fillna(False)
                                        | flat['Percent'].gt(0).fillna(False))
        m = flat[use].drop_duplicates(RECORD).merge(harvest, on=RECORD, suffixes=('', '_cp'))
        assert int(m['Quantity_cp'].isna().sum()) == 50
        assert int(m['Quantity_cp'].eq(0).sum()) == 3
