"""Mali EAC-I household gifts, including the 2014 value, independent of purchases."""
import pandas as pd
import pytest

import lsms_library as ll
from lsms_library import conversion, crop_expenditures, currency
from lsms_library.countries.Mali._ import mali
from lsms_library.local_tools import get_dataframe
from lsms_library.paths import countries_root

ROOT = countries_root() / 'Mali'
GIFT = ['Received_as_gift', 'Quantity_received_as_gift', 'Unit_received_as_gift',
        'Value_received_as_gift']
FARM = 'Farm-level'
WAVES = {'2014-15': ('EACIS2D_p2.dta', 's2dq'), '2017-18': ('eaci17_s07bp2.dta', 's7bq')}


def _build(monkeypatch, rows, *, coded=False):
    monkeypatch.chdir(ROOT / '_')
    farm = pd.DataFrame([dict(i='farm', input='urea', Purchased=False, Quantity_purchased=pd.NA,
                              Value_purchased=pd.NA, Quantity=pd.NA, crop=pd.NA, u=pd.NA,
                              Improved=pd.NA, _recorded_answer=False)])
    roster = pd.DataFrame(rows, columns=['s2dq05', 's2dq07a', 's2dq07b', 's2dq07c'])
    roster = roster.assign(i='farm', input='urea')
    frame = mali.eaci_farm_gifts(farm, roster, '2014-15', coded=coded)
    return mali.plot_inputs_finalize(frame)


def test_missing_answers_conflicting_units_and_zeros(monkeypatch):
    out = _build(monkeypatch, [('Non', None, None, None), ('Manquant', 0, 'Litre', 0),
                               ('Manquant', 2, 'Kilogramme', None)])
    assert len(out) == 1
    row = out.iloc[0]
    assert pd.isna(row.Received_as_gift) and pd.isna(row.Unit_received_as_gift)
    assert row.Quantity_received_as_gift == 2 and row.Value_received_as_gift == 0
    assert pd.isna(row.Quantity) and pd.isna(row.Value_purchased)
    yes = _build(monkeypatch, [('Non', None, None, None), ('Manquant', 3, None, 2),
                               ('Oui', 4, 'Kilogramme', 5)]).iloc[0]
    assert yes.Received_as_gift and pd.isna(yes.Unit_received_as_gift)
    assert yes.Quantity_received_as_gift == 7 and yes.Value_received_as_gift == 7


def test_unit_only_and_explicit_code_are_content(monkeypatch):
    row = _build(monkeypatch, [('Oui', None, 'Kilogramme', None)]).iloc[0]
    assert row.Received_as_gift and row.Unit_received_as_gift == 'Kg'
    assert pd.isna(row.Quantity_received_as_gift) and pd.isna(row.Value_received_as_gift)
    blank = [(None, None, None, None)]
    assert _build(monkeypatch, blank).empty
    assert _build(monkeypatch, [('Non', None, None, None)]).empty
    coded = _build(monkeypatch, blank, coded=pd.Series([True]))
    assert len(coded) == 1 and coded[GIFT].isna().all(axis=None)
    with pytest.raises(ValueError, match='gift unit'):
        _build(monkeypatch, [('Oui', 1, 'unlisted', 100)])


def test_value_is_monetary_and_quantity_does_not_scale(monkeypatch):
    assert set(GIFT) & currency._monetary_columns('plot_inputs', 'Mali') == {GIFT[-1]}
    assert set(GIFT) & currency._all_monetary_columns() == {GIFT[-1]}
    monkeypatch.setattr(conversion, '_load_factors', lambda: pd.DataFrame({
        'Country': ['Mali'], '_date': [pd.Timestamp('2014-01-01')], 'FX': [500.]}))
    df = pd.DataFrame({'t': ['2014-15'] * 3, 'Value_purchased': [1000., 500., None],
                       GIFT[-1]: [1500., 0., None], GIFT[1]: [10., 3., None]}).set_index('t')
    converted = conversion.convert(df, 'FX', country='Mali', interview_dates={})
    assert converted[GIFT[-1]].iloc[:2].tolist() == [3., 0.]
    assert converted.Value_purchased.iloc[:2].tolist() == [2., 1.]
    assert pd.isna(converted[GIFT[-1]].iloc[2])
    pd.testing.assert_series_equal(converted[GIFT[1]], df[GIFT[1]])


@pytest.mark.parametrize('view', ['households', 'purchases'])
def test_gift_changes_neither_expenditure_view(view):
    lines = pd.DataFrame({
        't': '2014-15', 'v': 'one', 'i': 'farm', 'input': ['Urea', 'Urea', 'Compost'],
        'plot_id': [FARM, '1_1', FARM], 'crop': mali.CROP_NA,
        'Purchased': [True, None, False], 'Quantity': [None, 4., None],
        'u': ['Unknown', 'Kg', 'Unknown'], 'Quantity_purchased': [2., None, None],
        'Unit_purchased': ['Kg', None, None], 'Value_purchased': [500., None, None],
        GIFT[0]: [True, None, True], GIFT[1]: [1., None, 2.], GIFT[2]: ['Kg', None, 'Kg'],
        GIFT[3]: [500., None, 3000.],
    }).set_index(['t', 'v', 'i', 'plot_id', 'input', 'crop'])
    bare = crop_expenditures.build(lines.iloc[:2].drop(columns=GIFT), None, None, 'Mali', view=view)
    actual = crop_expenditures.build(lines, None, None, 'Mali', view=view)
    assert actual.Expenditure.sum() == 500
    pd.testing.assert_frame_equal(actual, bare, check_exact=True)


def _type(label, wave):
    # Read the release's text directly, including the truncated 2014 labels.
    if wave == '2014-15' and label == 'Engrais inorganiques - Co':
        return 'Complexe (céréale or coton)'
    if wave == '2017-18' and label in ('Engrais inorganiques - Complexe céréale',
                                      'Engrais inorganiques - Complexe coton'):
        return label.split(' - ')[1]
    label = label.strip()
    if label == 'Produits phytosanitaires':
        return label
    for token, kind in ((' - Ur', 'Urea'), (' - DA', 'DAP'), (' - NP', 'NPK'),
                        (' - Fumu', 'Manure'), ('Engrais organiques - Comp', 'Compost'),
                        ('Engrais organiques', 'Other organic'), ('inorganiqu', 'Other inorganic'),
                        ('Autres produits', 'Other phytosanitary'), ('Herbicides', 'Herbicide'),
                        ('Fongicides', 'Fungicide'), ('Pesticides', 'Pesticide')):
        if token in ' '.join(label.split()):
            return kind
    raise AssertionError('unmapped input type')


def _oracle(wave):
    filename, p = WAVES[wave]
    raw = get_dataframe(str(ROOT / wave / 'Data' / filename), missing_codes=False)
    mapper = mali.eaci14_i if wave == '2014-15' else mali.eaci17_i
    raw['i'] = raw[['grappe', 'menage' if wave == '2014-15' else 'exploitation']].apply(mapper, axis=1)
    raw['input'] = raw[p + '01'].astype('string').map(lambda s: _type(s, wave))
    gate = raw[p + '05'].astype('string').str.strip()
    amounts = pd.to_numeric(raw[p + '07a'])
    units = raw[p + '07b'].astype('string').str.strip()
    raw['yes'], raw['no'], raw['missing'] = [gate.eq(s) for s in ('Oui', 'Non', 'Manquant')]
    raw['detail'] = amounts.notna() | units.notna()
    raw['amount'] = amounts.mask(amounts.eq(9999)) if wave == '2014-15' else amounts
    raw['unit'] = units.replace({'Manquant': pd.NA, 'Kilogramme': 'Kg',
                                 'Charette asine': 'Cart (donkey)', 'Charette bovine': 'Cart (ox)'})
    if wave == '2014-15':
        money = pd.to_numeric(raw['s2dq07c'])
        assert (amounts.eq(9999).sum(), money.eq(999999).sum()) == (118, 100)
        raw['value'] = money.mask(money.eq(999999))
        positive = raw['value'].gt(0)
        assert (positive.sum(), raw.loc[positive, 'i'].nunique()) == (126, 91)
        assert raw['value'].eq(0).sum() == 48 and raw['value'].sum() == 1852850
        gifts = raw[raw['value'].notna()]
        pooled = gifts[gifts.duplicated(['i', 'input'], keep=False)]
        assert len(pooled) == 4 and pooled.input.eq('Produits phytosanitaires').all()
        paid = pd.to_numeric(pooled.s2dq09c)
        assert pooled.value.gt(0).all() and paid.mask(paid.isin([99999, 999998, 999999])).isna().all()
        groups = pooled.groupby(['i', 'input'])
        assert groups.size().tolist() == [2, 2] and sorted(groups.unit.nunique()) == [1, 2]
        assert (raw.missing & raw.amount.gt(0)).sum() == 12
        assert (raw.detail & raw.input.eq('Produits phytosanitaires')).sum() == 69
    else:
        assert 's7bq07c' not in raw
        assert raw.yes.sum() == 455 and (raw.yes & amounts.isna()).sum() == 7
        raw['value'] = float('nan')

    grouped = raw.groupby(['i', 'input'])
    flags = grouped[['yes', 'no', 'missing', 'detail']].any()
    flags[GIFT[0]] = pd.Series(pd.NA, index=flags.index, dtype='boolean')
    flags.loc[flags.no & ~flags.missing, GIFT[0]] = False
    flags.loc[flags.yes, GIFT[0]] = True
    flags[GIFT[1]] = grouped['amount'].sum(min_count=1)
    relevant = raw[raw.amount.notna() | raw.unit.notna()]
    flags[GIFT[2]] = relevant.groupby(['i', 'input'])['unit'].agg(
        lambda u: u.iloc[0] if u.notna().all() and u.nunique() == 1 else pd.NA)
    flags[GIFT[3]] = grouped['value'].sum(min_count=1)
    return flags


@pytest.mark.requires_s3
@pytest.mark.parametrize('wave', WAVES)
def test_every_gift_matches_the_released_lines_in_country_and_feature(wave):
    source = _oracle(wave)
    for out in (ll.Country('Mali').plot_inputs(waves=[wave]),
                ll.Feature('plot_inputs')(['Mali'], waves=[wave])):
        d = out.reset_index()
        if wave == '2017-18' and GIFT[-1] not in d:
            # An all-missing optional column may be absent on a single-wave read.
            d[GIFT[-1]] = pd.NA
        assert d.loc[d.plot_id.ne(FARM), GIFT].isna().all(axis=None)
        farm = d[d.plot_id.eq(FARM)].set_index(['i', 'input'])
        assert farm.index.is_unique and farm.index.isin(source.index).all()
        assert source.index[source.detail].isin(farm.index).all()
        expected = source.reindex(farm.index)
        for col, dtype in zip(GIFT, ('boolean', 'Float64', 'string', 'Float64')):
            assert farm[col].astype(dtype).equals(expected[col].astype(dtype)), col
        got = (len(farm), farm[GIFT[0]].sum(), farm[GIFT[0]].isna().sum(),
               farm[GIFT[1]].count(), farm[GIFT[2]].count(), farm[GIFT[3]].count())
        assert got == ((3298, 183, 271, 341, 171, 172) if wave == '2014-15'
                       else (11517, 443, 0, 436, 443, 0))
        if wave == '2014-15':
            money = farm[GIFT[3]]
            assert (money.gt(0).sum(), money.eq(0).sum(), money.sum()) == (124, 48, 1852850)
