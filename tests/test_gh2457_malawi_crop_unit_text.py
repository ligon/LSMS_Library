"""GH #2457: kilograms of a Malawi crop line whose unit is 13 OTHER (SPECIFY).

A text that states a weight gives that weight.  In 2019-20, a text that names a unit of the
round's own crop factor file gives the file's figure.  Every other text gives nothing.
"""
from __future__ import annotations

import importlib.util
import sys

import pandas as pd
import pytest

from lsms_library.derivations import derivation_records
from lsms_library.paths import countries_root

MALAWI_ = countries_root() / 'Malawi' / '_'
OTHER = 'Other (Specify)'
KEY = 'Malawi::crop_production::'
WAVES = ('2010-11', '2016-17', '2019-20', '2024-25')
SIDES = {'harvest': ('u', 'Quantity', 'Quantity_kg'),
         'sold': ('Unit_sold', 'Quantity_sold', 'Quantity_sold_kg')}


@pytest.fixture(scope='module')
def mw():
    path = MALAWI_ / 'malawi.py'
    sys.path.insert(0, str(MALAWI_))
    try:
        spec = importlib.util.spec_from_file_location('malawi_gh2457', path)
        mod = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(mod)
    finally:
        sys.path.remove(str(MALAWI_))
    return mod


@pytest.fixture()
def factors():
    """The two factor files in small: maize pails by region, and mango pieces."""
    seasonal = pd.DataFrame({'crop_code': ['MAIZE LOCAL'] * 3, 'condition': ['S: Shelled'] * 3,
                             'region': ['North', 'Central', 'Central'], 'unit_code': ['14', '14', '5'],
                             'conversion': [9.0, 10.0, 20.0]})
    tree = pd.DataFrame({'crop_code': ['MANGO'], 'region': ['Central'], 'unit_code': ['9'],
                         'conversion': [0.25]})
    return seasonal, tree


def _harvest(mw, rows, **kw):
    """rows: household, crop code, quantity, unit code, state code, text, region."""
    d = pd.DataFrame(rows, columns=['hhid', 'crop', 'q', 'unit', 'state', 'text', 'region'])
    d['plot'] = 'p1'
    return mw._harvest_block(d, hhid='hhid', plotkey='plot', cropcode='crop', qty='q', unit='unit',
                             condition='state', plant_m=None, plant_y=None, harv_m=None,
                             perennial=False, t='2019-20', unit_text='text', **kw)


def _sale(mw, rows, **kw):
    """rows: household, crop code, quantity, unit code, state code, value, text, region."""
    d = pd.DataFrame(rows, columns=['hhid', 'crop', 'q', 'unit', 'state', 'value', 'text', 'region'])
    d['sold'] = 1
    return mw._sale_block(d, hhid='hhid', cropcode='crop', sold_flag='sold', qty_sold='q',
                          value_sold='value', unit_sold='unit', condition='state',
                          perennial=False, unit_sold_text='text', **kw)


def _table(mw, harvest, sale, wave='2019-20'):
    return mw.assemble_crop_production(wave, harvest, sale).reset_index()


class TestTexts:
    @pytest.mark.parametrize('text,kg', [
        ('70 KG BAG', 70), (' 70kg  bag ', 70), ('HALF BAG OF 50KG', 25), ('TONNES', 1000),
        ('5KG BUCKET', 5), ('90 KILLOGRAM BAGS', 90)])
    def test_a_stated_weight(self, mw, text, kg):
        assert mw.derive_kg_in_unit_text(pd.Series([text]))[0] == kg

    @pytest.mark.parametrize('text', [
        '5L BUCKET', '40 LITERS BASIN', '1 90 KG', '1 TON', '3 TON TRUCK', '8 BALES OF 110 KG',
        '100KG SHELLED & 150KG UNSHELLED', '09KG BAG', '50KG AND HALF', 'HALF KG', '90', 'GRAMS',
        'SACK OF 50KG MAIZE', 'TANS', 'MKOKO', 'PIECES', '', None])
    def test_not_a_stated_weight(self, mw, text):
        assert mw.derive_kg_in_unit_text(pd.Series([text], dtype=object)).isna().all()

    def test_every_text_is_normalised_and_read_once(self, mw):
        texts = [t for ts in [*mw._UNIT_TEXT_KG.values(), *mw._UNIT_TEXT_FILE_CODE.values()] for t in ts]
        assert len(texts) == len(set(texts))
        assert list(mw._normalise_unit_text(pd.Series(texts))) == texts
        assert not set(texts) & set(mw._UNIT_TEXT_RECODE)

    def test_the_number_in_a_text_is_its_weight(self, mw):
        for kg, texts in mw._UNIT_TEXT_KG.items():
            for text in texts:
                digits = ''.join(c for c in text if c.isdigit())
                assert float(digits or 1000) * (0.5 if text.startswith('HALF') else 1) == kg, text


class TestNamedUnits:
    def test_only_the_files_own_cell(self, mw, factors):
        f = mw.crop_unit_text_factors(*factors)
        got = mw.derive_kg_of_named_unit(
            pd.Series(['PAIL MEDIUM', 'medium pail', 'PAIL MEDIUM', 'PAIL MEDIUM', 'PAIL MEDIUM', 'HEAP']),
            [1, 1, 1, 2, 1, 1], ['shelled', 'shelled', 'unshelled', 'shelled', 'shelled', 'shelled'],
            ['Central', 'North', 'Central', 'Central', 'South', 'Central'], f)
        assert got.fillna(-1).tolist() == [10, 9, -1, -1, -1, -1]

    def test_numeric_factor_answers_survive_label_matching(self, mw, factors):
        seasonal, tree = factors
        labels = {'seasonalcrop': {'crop_code': {12: 'MAIZE LOCAL'}, 'condition': {4: 'S: Shelled'},
                                   'region': {91: 'North', 92: 'Central'}},
                  'tree': {'crop_code': {7: 'MANGO'}, 'region': {27: 'Central'}}}
        raw = mw.crop_unit_text_factors(
            seasonal.assign(crop_code=12, condition=4, region=[91, 92, 92]),
            tree.assign(crop_code=7, region=27), value_labels=labels)
        pd.testing.assert_series_equal(raw['kg'], mw.crop_unit_text_factors(seasonal, tree))
        first = 'ihs_seasonalcropconversion_factor_2020.'
        second = 'ihs_treeconversion_factor_2020.'
        maize = raw.loc[(1, 'shelled', 'Central', '14')]
        assert [maize[first + col] for col in ('crop_code', 'condition', 'region', 'unit_code', 'conversion')] == [
            12, 4, 92, '14', 10.]
        assert pd.isna(maize[second + 'crop_code'])
        mango = raw.loc[(1004, mw._CONDITION_UNKNOWN, 'Central', '9')]
        assert [mango[second + col] for col in ('crop_code', 'region', 'unit_code', 'conversion')] == [
            7, 27, '9', .25]
        assert pd.isna(mango[first + 'condition'])

    def test_two_figures_for_one_unit_are_refused(self, mw, factors):
        seasonal, tree = factors
        with pytest.raises(ValueError, match='two figures'):
            mw.crop_unit_text_factors(pd.concat([seasonal, seasonal]), tree)

    @pytest.mark.parametrize('field,codes', [
        ('case_id', [3, 1, 2, 100, 2]), ('y4_hhid', [300, 100, 200, 1, 200])])
    def test_region_comes_from_the_households_own_cover(self, mw, field, codes):
        cover = pd.DataFrame({field: ['a', 'b', 'c', 'd', None], 'region': codes})
        frame = pd.DataFrame({field: ['c', 'a', 'x', 'b', 'd', None]})
        got = mw.cover_region(frame, field, cover)
        assert got.fillna('-').tolist() == ['Central', 'South', '-', 'North', '-', '-']

    def test_duplicate_cover_does_not_choose_a_region(self, mw):
        cover = pd.DataFrame({'y4_hhid': [1, 1], 'region': [100, 300]})
        with pytest.raises(ValueError, match='multiple covers'):
            mw.cover_region(cover, 'y4_hhid', cover)

    def test_the_same_unit_keeps_its_distinct_crop_states(self, mw, factors):
        seasonal, tree = factors
        other = seasonal.iloc[[1]].assign(condition='U: Unshelled', conversion=7.)
        f = mw.crop_unit_text_factors(pd.concat([seasonal, other], ignore_index=True), tree)
        got = mw.derive_kg_of_named_unit(pd.Series(['MEDIUM PAIL'] * 2), [1, 1],
                                       ['shelled', 'unshelled'], ['Central'] * 2, f)
        assert got.tolist() == [10., 7.]


class TestRows:
    def test_harvest_and_sale(self, mw, factors):
        kw = dict(region='region', unit_factors=mw.crop_unit_text_factors(*factors))
        out = _table(mw, [_harvest(mw, [
            ('a', 1, 3., 13, 1, '70 KG BAG', 'Central'), ('b', 1, 3., 13, 1, 'PAIL MEDIUM', 'Central'),
            ('c', 1, 3., 13, 1, 'BASIN', 'Central'), ('d', 1, 3., 2, 1, '70 KG BAG', 'Central')], **kw)],
            [_sale(mw, [
                ('a', 1, 2., 13, 1, 500., '70 KG BAG', 'Central'),
                ('b', 1, 1., 13, 1, 90., 'PAIL MEDIUM', 'Central'),
                ('c', 1, 2., 13, 1, 80., 'BASIN', 'Central'),
                ('e', 1, 1., 13, 1, 900., 'TONNE', 'Central')], **kw)]).set_index('i')
        assert out['Quantity_kg'].dropna().to_dict() == {'a': 210., 'b': 30.}
        assert out['Quantity_sold_kg'].dropna().to_dict() == {'a': 140., 'b': 10., 'e': 1000.}
        assert out.loc[['a', 'b', 'c'], 'u'].eq(OTHER).all() and out.loc['e', 'Unit_sold'] == OTHER
        assert KEY + 'harvest-kg-in-unit-text' in out.loc['a', 'Derivation']
        assert KEY + 'sold-kg-in-unit-text' in out.loc['a', 'Derivation']
        assert KEY + 'harvest-kg-factor-of-unit-text' in out.loc['b', 'Derivation']
        assert KEY + 'sold-kg-factor-of-unit-text' in out.loc['b', 'Derivation']
        assert out.loc['e', 'Derivation'] == KEY + 'sold-kg-in-unit-text'
        assert out.loc[['c', 'd'], 'Derivation'].isna().all()

    def test_a_stated_weight_precedes_a_file_figure(self, mw, factors, monkeypatch):
        # The lists are disjoint today. A future overlap must still prefer
        # the respondent's explicit figure over any published conversion.
        monkeypatch.setitem(mw._FILE_CODE_OF_TEXT, '70 KG BAG', '14')
        options = dict(region='region', unit_factors=mw.crop_unit_text_factors(*factors))
        rows = _harvest(mw, [('a', 1, 2., 13, 1, '70 KG BAG', 'Central')], **options)
        assert rows['_kg_per_unit'].tolist() == [70.]
        assert rows['_kg_source'].tolist() == ['text']

    def test_no_factor_file_no_figure(self, mw):
        out = _harvest(mw, [('b', 1, 3., 13, 1, 'PAIL MEDIUM', 'Central')])
        assert out['_kg_per_unit'].isna().all()

    @pytest.mark.parametrize('second,kg', [('100 KG BAG', 340.), ('BASIN', None)])
    def test_a_summed_row_needs_a_weight_on_every_line(self, mw, second, kg):
        rows = [('a', 1, 2., 13, 1, '70 KG BAG', None), ('a', 1, 2., 13, 1, second, None)]
        out = _table(mw, [_harvest(mw, rows)], [_sale(mw, [r[:5] + (10.,) + r[5:] for r in rows])])
        assert len(out) == 1 and out['Quantity'][0] == 4 and out['Quantity_sold'][0] == 4
        for column in ('Quantity_kg', 'Quantity_sold_kg'):
            assert (out[column].isna().all() if kg is None else out[column][0] == kg)
        assert out['Derivation'].isna().all() == (kg is None)

    def test_a_zero_line_needs_no_weight_and_gets_none(self, mw):
        rows = [('a', 1, 2., 13, 1, '70 KG BAG', None), ('a', 1, 0., 13, 1, 'BASIN', None),
                ('b', 1, 0., 13, 1, '70 KG BAG', None)]
        out = _table(mw, [_harvest(mw, rows)], []).set_index('i')
        assert out.loc['a', 'Quantity_kg'] == 140 and pd.isna(out.loc['b', 'Quantity_kg'])
        assert pd.isna(out.loc['b', 'Derivation'])

    def test_two_claims_on_one_sale_are_refused(self, mw):
        sale = _sale(mw, [('a', 1, 2., 13, 1, 10., '70 KG BAG', None)])
        with pytest.raises(ValueError, match='kilograms twice'):
            mw.attach_sold_kg(pd.DataFrame(index=[0]), [sale, sale])

    def test_a_sale_that_finds_two_rows_is_refused(self, mw):
        sale = _sale(mw, [('a', 1, 2., 13, 1, 10., '70 KG BAG', None)])
        row = pd.DataFrame({'i': ['a', 'a'], '_crop_code': [1, 1], 'Unit_sold': [OTHER] * 2,
                            'Condition_sold': ['shelled'] * 2, 'Derivation': [pd.NA] * 2})
        for frame in (row, row.iloc[:0]):
            with pytest.raises(ValueError, match='1 sales have kilograms'):
                mw.attach_sold_kg(frame, [sale])


def test_registered_keys(mw):
    records = derivation_records('Malawi')
    for (side, source), key in mw.UNIT_TEXT_KG_KEYS.items():
        rec = records[key]
        assert list(rec.waves) == (['2019-20'] if source == 'factor' else list(WAVES))
        assert list(rec.columns) == ['Quantity_kg' if side == 'harvest' else 'Quantity_sold_kg']
        rec.resolve()


def test_the_2024_prefix_is_the_shared_one(mw):
    assert mw._CROP_2024_SOURCES[0]['prefix'] == mw.CS_24


@pytest.fixture(scope='module')
def served():
    import lsms_library as ll
    return ll.Country('Malawi').crop_production().reset_index()


@pytest.mark.requires_s3
class TestServed:
    #: Rows with kilograms, and their total, per side and round.
    EXPECTED = {
        ('harvest', '2010-11'): (6, 5380.0), ('harvest', '2016-17'): (80, 58392.5),
        ('harvest', '2019-20'): (131, 112405.6), ('harvest', '2024-25'): (102, 180260.0),
        ('sold', '2010-11'): (1, 16000.0), ('sold', '2016-17'): (21, 21895.0),
        ('sold', '2019-20'): (37, 798169.3), ('sold', '2024-25'): (45, 128835.0)}

    @pytest.mark.parametrize('side,n,kg', [('harvest', 7, 311.219), ('sold', 3, 173.25)])
    def test_2019_panel_factor_rows_follow_the_household_cover(self, served, side, n, kg):
        factor = served['Derivation'].str.contains(side + '-kg-factor-of-unit-text', na=False)
        rows = served[factor & ~served['i'].str.startswith('cs-19-')]
        assert len(rows) == n and rows['t'].eq('2019-20').all()
        assert rows[SIDES[side][2]].sum() == pytest.approx(kg, abs=.001)

    def test_rows_and_kilograms(self, served):
        got = {}
        for side, (_, _, kg) in SIDES.items():
            for t, g in served[served[kg].notna()].groupby('t'):
                got[side, t] = (len(g), round(float(g[kg].sum()), 1))
        assert got == self.EXPECTED

    @pytest.mark.parametrize('side', SIDES)
    def test_only_keyed_other_rows_have_kilograms(self, served, side):
        unit, quantity, kg = SIDES[side]
        has = served[kg].notna()
        assert served.loc[has, unit].eq(OTHER).all() and served.loc[has, quantity].gt(0).all()
        keyed = served['Derivation'].fillna('').str.contains(f'{side}-kg-(?:in|factor-of)-unit-text')
        assert keyed.astype(bool).equals(has)

    @pytest.mark.parametrize('side', SIDES)
    @pytest.mark.parametrize('wave', WAVES)
    def test_inputs_give_the_served_kilograms(self, served, wave, side):
        import lsms_library as ll
        country = ll.Country('Malawi')
        unit, quantity, kg = SIDES[side]
        sources = ['in', 'factor-of'] if wave == '2019-20' else ['in']
        raw = pd.concat([country.derivation_inputs(f'{KEY}{side}-kg-{s}-unit-text', wave=wave)
                         for s in sources])
        q = 'ag_g13a ag_p09a' if side == 'harvest' else 'ag_i02a ag_q02a'
        amount = sum(pd.to_numeric(raw[c], errors='coerce').fillna(0) for c in q.split() if c in raw)
        raw = (amount * raw['kg_per_unit'].astype(float)).rename('kg').reset_index()
        rows = served[served['t'].eq(wave) & served[kg].notna()]
        by = ['i', 'plot_id', 'production_obs'] if side == 'harvest' else ['i']
        want = rows.assign(kg=rows[kg].astype(float)).groupby(by)['kg'].sum()
        got = raw.groupby(by)['kg'].sum()
        differs = False
        try:
            pd.testing.assert_series_equal(got, want, check_names=False, check_index_type=False)
        except AssertionError:
            differs = True
        if differs:
            pytest.fail(f'{wave} {side} source weights do not exactly cover the served keys', pytrace=False)

@pytest.mark.parametrize('side', SIDES)
@pytest.mark.parametrize('source', ['in', 'factor-of'])
def test_no_2013_unit_text_inputs(side, source):
    import lsms_library as ll
    key = f'{KEY}{side}-kg-{source}-unit-text'
    with pytest.raises(KeyError, match='2013-14'):
        ll.Country('Malawi', preload_panel_ids=False).derivation_inputs(key, wave='2013-14')


def test_no_factor_inputs_in_another_round():
    import lsms_library as ll
    with pytest.raises(KeyError, match='2024-25'):
        ll.Country('Malawi', preload_panel_ids=False).derivation_inputs(
            KEY + 'sold-kg-factor-of-unit-text', wave='2024-25')


@pytest.mark.requires_s3
@pytest.mark.parametrize('side,n_panel,n_xs', [('harvest', 7, 19), ('sold', 3, 6)])
def test_factor_inputs_replay_both_covers_and_the_original_file_cells(mw, served, side, n_panel, n_xs):
    import lsms_library as ll
    from lsms_library.local_tools import get_dataframe

    wave = '2019-20'
    folder = MALAWI_.parent / wave / 'Data'

    def read(name):
        return get_dataframe(str(folder / name), convert_categoricals=False, missing_codes=False)

    key = f'{KEY}{side}-kg-factor-of-unit-text'
    lines = ll.Country('Malawi').derivation_inputs(key, wave=wave).reset_index()
    assert len(lines) == n_panel + n_xs
    # Re-read numeric codes independently from each cover before decoding.
    assert pd.api.types.is_numeric_dtype(lines['region'])
    for half, count, filename, field, scale in [
            ('panel', n_panel, 'Panel/hh_mod_a_filt_19.dta', 'y4_hhid', 100),
            ('xs', n_xs, 'Cross_Sectional/hh_mod_a_filt.dta', 'case_id', 1)]:
        rows = lines[lines['half'].eq(half)]
        assert len(rows) == count
        cover = read(filename).dropna(subset=[field]).set_index(field)
        codes = rows[field].map(cover['region'])
        if not codes.eq(rows['region']).fillna(False).all():
            pytest.fail(f'{side} {half} disagrees with the raw household cover', pytrace=False)
        assert codes.div(scale).isin([1, 2, 3]).all()
        assert codes.div(scale).map({1: 'North', 2: 'Central', 3: 'South'}).eq(rows['factor_region']).all()

    # File prefixes distinguish each factor's crop_code and region from
    # the identically named crop record and household cover fields.
    recovered = pd.Series(index=lines.index, dtype=float)
    modules = {'harvest': [('G', 'seasonalcrop', 'ag_g13a'), ('P', 'tree', 'ag_p09a')],
               'sold': [('I', 'seasonalcrop', 'ag_i02a'), ('Q', 'tree', 'ag_q02a')]}
    for module, kind, quantity in modules[side]:
        name = f'ihs_{kind}conversion_factor_2020'
        cols = ['crop_code', 'region', 'unit_code', 'conversion']
        if kind == 'seasonalcrop':
            cols.append('condition')
        file = f'Cross_Sectional/{name}.dta'
        original = read(file)[cols]
        labels = get_dataframe(str(folder / file), categories_only=True)
        use = lines['module'].eq(module)
        prefixed = [f'{name}.{k}' for k in cols]
        assert lines.loc[~use, prefixed].isna().all().all()
        cells = lines.loc[use, prefixed].set_axis(cols, axis=1)
        assert cells.notna().all().all()
        assert cells['region'].map(labels['region']).eq(lines.loc[use, 'factor_region']).all()
        assert pd.MultiIndex.from_frame(cells).isin(pd.MultiIndex.from_frame(original)).all()
        # The selected cell belongs to this line's variety, state and container.
        crop = lines.loc[use, 'crop_code']
        unit = quantity[:-1] + 'b'
        text = mw._normalise_unit_text(lines.loc[use, unit + '_oth'])
        assert cells['unit_code'].astype(str).str.strip().eq(text.map(mw._FILE_CODE_OF_TEXT)).fillna(False).all()
        variety = cells['crop_code'].map(labels['crop_code'])
        if kind == 'seasonalcrop':
            assert variety.map(mw._IHS5_SEASONAL_CROPS).eq(crop).fillna(False).all()
            state = cells['condition'].map(labels['condition']).map(mw._IHS5_CONDITIONS)
            assert state.eq(mw._crop_conditions(lines.loc[use, unit[:-1] + 'c'])).fillna(False).all()
        else:
            if module == 'P':
                crop = crop.fillna(lines.loc[use, 'ag_p0c'])
            recoded = (crop + 1000).replace(mw._PERENNIAL_RECODE)
            assert variety.map(mw._IHS5_TREE_CROPS).eq(recoded).fillna(False).all()
        assert cells['conversion'].eq(lines.loc[use, 'kg_per_unit']).all()
        recovered.loc[use] = lines.loc[use, quantity].astype(float) * cells['conversion'].astype(float)
    assert recovered.notna().all()
    rows = served[served.Derivation.str.contains(key, regex=False, na=False)]
    by = ['i', 'plot_id', 'production_obs'] if side == 'harvest' else ['i', 'crop']
    got = lines.assign(kg=recovered).groupby(by, dropna=False)['kg'].sum()
    want = rows.groupby(by, dropna=False)[SIDES[side][2]].sum()
    if not (got.index.equals(want.index) and got.eq(want).fillna(False).all()):
        pytest.fail(f'{side} published cells disagree with the served totals', pytrace=False)


@pytest.mark.requires_s3
def test_the_input_reader_keeps_blank_fields_of_the_other_sale_module():
    import lsms_library as ll
    raw = ll.Country('Malawi').derivation_inputs(KEY + 'sold-kg-in-unit-text', wave='2010-11')
    assert len(raw) == 1
    for module in ('i', 'q'):
        text = f'ag_{module}02b_os'
        assert text in raw
        if not raw['module'].eq(module.upper()).any():
            assert raw[text].isna().all()
