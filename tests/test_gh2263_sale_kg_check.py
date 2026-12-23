"""``crop_valuation.sale_kg_check``: a sale's two amounts, compared (issue 2263).

``Quantity_kg`` is the total kilograms of the sold portion, ``Quantity`` the
amount in the seller's unit.  A report: nothing is served or changed by it.
"""
import json

import pandas as pd
import pytest

from lsms_library import crop_valuation as V
from tests.served_data import held
from tests.test_gh2015_crop_valuation import W, FakeCountry, frame, row

EMC = 'Burkina_Faso::crop_disposition::emc-plate-kg'
OWN = 'Burkina_Faso::crop_disposition::sold-kg-estimate'


def sale(i, q, u, kg, **kw):
    return row(i, 'sold', q, u, value=kw.pop('value', 100.0), kg=kg, **kw)


def check(rows, country='Burkina_Faso', **columns):
    df = frame(rows)
    for name, values in columns.items():
        df[name] = pd.array(values, dtype='string')
    return V.sale_kg_check(df, country=country)


def one(out, i, crop='Mais'):
    got = out.xs((i, crop), level=['i', 'crop'])
    assert len(got) == 1
    return got.iloc[0]


def test_a_sale_in_kilograms_is_compared_with_itself():
    out = check([sale('a', 10.0, 'Kg', 10.0), sale('b', 10.0, 'Kg', 120.0),
                 sale('c', 10.0, 'Kg', 0.5), sale('d', 10.0, 'Kg', None)])
    a, b, c, d = (one(out, i) for i in 'abcd')
    assert (a['kg_ratio'], b['kg_ratio'], c['kg_ratio']) == (1.0, 12.0, 0.05)
    assert (b['unit_kind'], b['kg_per_unit'], b['kg_per_unit_source']) == (
        'kilograms', 1.0, 'unit_is_kg')
    assert (b['Quantity'], b['Quantity_kg']) == (10.0, 120.0)            # both answers kept
    assert pd.isna(d['kg_ratio']) and d['comparison'] == 'no_kilograms'  # not an agreement
    got = out.attrs[V.SALE_KG_ATTRS_KEY]['Burkina_Faso'][W]['kilograms']
    assert got == {'sales': 4, 'comparison': {'compared': 3, 'no_kilograms': 1},
                   'kg_per_unit_source': {'unit_is_kg': 4}, 'equal': 1,
                   'ratio': {'below_0.1': 1, '0.5_to_2': 1, 'above_10': 1}}
    json.dumps(out.attrs[V.SALE_KG_ATTRS_KEY])


def test_a_stated_package_size_is_used_once_and_the_sellers_are_still_counted():
    rows = [sale('a', 3.0, 'Sac (100 Kg)', 300.0), sale('b', 3.0, 'Sac (100 Kg)', 100.0),
            sale('c', 1.0, 'Sac (100 Kg)', 90.0)]
    b = one(check(rows), 'b')
    assert (b['unit_kind'], b['kg_per_unit_source'], b['kg_per_unit']) == (
        'stated_mass', 'stated_mass', 100.0)
    assert b['kg_ratio'] == pytest.approx(1 / 3)
    assert (b['kg_per_unit_others'], b['other_sellers']) == (95.0, 2)    # a 100, c 90


def test_a_local_unit_takes_the_other_sellers_median_one_vote_each():
    """b's own report is left out; c sells twice, in two clusters, and votes once
    with its total (30 kg over 3 Tas)."""
    rows = [sale('a', 1.0, 'Tas', 2.0), sale('b', 2.0, 'Tas', 400.0),
            sale('c', 1.0, 'Tas', 4.0), sale('c', 2.0, 'Tas', 26.0, v='B'),
            sale('d', 1.0, 'Tas', 3.0)]
    b = one(check(rows), 'b')
    assert (b['unit_kind'], b['kg_per_unit_source']) == ('local', 'other_sellers')
    assert (b['kg_per_unit_others'], b['other_sellers']) == (3.0, 3)     # 2, 10, 3
    assert b['kg_ratio'] == pytest.approx(400 / 6)


def test_sellers_support_only_their_own_crop_state_unit_and_wave():
    rows = [sale('a', 1.0, 'Tas', 2.0), sale('b', 1.0, 'Tas', 9.0, crop='Mil'),
            sale('c', 1.0, 'Tas', 9.0, condition='Epis'), sale('d', 1.0, 'Panier', 9.0),
            {**sale('e', 1.0, 'Tas', 9.0), 't': '2018-19'}]
    out = check(rows)
    assert (out['other_sellers'] == 0).all() and (out['comparison'] == 'no_reference').all()
    assert out['kg_ratio'].isna().all()


def test_a_weight_computed_from_the_quantity_checks_nothing():
    """Two plate sales weighed at the library's own rate: neither is compared,
    and neither counts as a seller's report for the third."""
    rows = [sale(i, 2.0, 'Plat yorouba', 6.0) for i in 'ab'] + [
        sale('c', 2.0, 'Plat yorouba', 5.0), sale('d', 1.0, 'Plat yorouba', 2.0)]
    out = check(rows, Derivation=[EMC, f'x+{EMC}', OWN, OWN])
    assert one(out, 'a')['comparison'] == one(out, 'b')['comparison'] == 'derived_weight'
    assert out['weight_derived'].tolist().count(True) == 2 and pd.isna(one(out, 'a')['kg_ratio'])
    c = one(out, 'c')
    assert (c['comparison'], c['other_sellers'], c['kg_per_unit']) == ('compared', 1, 2.0)


def test_a_valued_frames_filled_kilograms_are_derived():
    """The valuation fills a Kg sale's missing kilograms from its label; read as a
    report they would agree with it by construction."""
    df = frame([sale('a', 10.0, 'Kg', None), sale('b', 10.0, 'Kg', 11.0)])
    out = V.sale_kg_check(V.value_disposition(FakeCountry(), df))
    assert one(out, 'a')['Quantity_kg'] == 10.0
    assert (one(out, 'a')['comparison'], bool(one(out, 'a')['weight_derived'])) == (
        'derived_weight', True)
    assert one(out, 'b')['kg_ratio'] == pytest.approx(1.1)
    assert list(out.attrs[V.SALE_KG_ATTRS_KEY]) == ['Mali']               # from the attrs


def test_units_nobody_shares_have_no_sellers():
    """A catch-all label and a missing unit name no common unit; a litre is no mass."""
    rows = ([sale(f'a{k}', 1.0, 'Autre', 5.0) for k in range(3)]
            + [sale(f'b{k}', 1.0, None, 5.0, crop='Mil') for k in range(3)]
            + [sale('l', 1.0, 'Litre', 1.0, crop='Lait')])
    out = check(rows)
    assert (out['comparison'] == 'no_reference').all() and (out['other_sellers'] == 0).all()
    assert (out['unit_kind'] == 'local').all()


def test_which_rows_are_reported_and_why_one_is_not_compared():
    rows = [sale('no', 0.0, None, None, response='gate-no'),
            row('use', 'consumed', 1.0, 'Kg', kg=1.0),
            sale('coded', None, 'Kg', 30.0, response='coded'),
            sale('odd', 1.0, 'Kg', 1.0, response='contradicts-gate'),
            sale('blank', None, 'Kg', 30.0), sale('ok', 1.0, 'Kg', 1.0)]
    df = frame(rows)
    before = df.copy(deep=True)
    out = V.sale_kg_check(df, country='Mali')
    assert dict(zip(out.index.get_level_values('i'), out['comparison'])) == {
        'coded': 'not_reported', 'odd': 'not_reported', 'blank': 'no_quantity', 'ok': 'compared'}
    assert out.index.isin(df.index).all() and out.index.names == df.index.names
    assert set(out['comparison']) <= set(V.SALE_KG_COMPARISONS)
    pd.testing.assert_frame_equal(df, before)


def test_the_country_is_read_or_asked_for_never_guessed():
    df = frame([sale('a', 1.0, 'Kg', 1.0)])
    with pytest.raises(V.SaleKgCheckError, match='country='):
        V.sale_kg_check(df)
    with pytest.raises(V.SaleKgCheckError, match='Quantity_kg'):
        V.sale_kg_check(df.drop(columns='Quantity_kg'), country='Mali')
    both = pd.concat({'Mali': frame([sale('a', 1.0, 'Tas', 2.0)]),
                      'Burkina_Faso': frame([sale('b', 1.0, 'Tas', 9.0)])}, names=['country'])
    out = V.sale_kg_check(both)
    assert (out['other_sellers'] == 0).all()                    # no vote crosses a border
    assert sorted(out.attrs[V.SALE_KG_ATTRS_KEY]) == ['Burkina_Faso', 'Mali']
    empty = V.sale_kg_check(df.iloc[0:0], country='Mali')
    assert len(empty) == 0 and list(empty.columns) == list(out.columns)


def test_every_registered_weight_is_a_report_or_a_computation():
    """A new crop_disposition key on Quantity_kg must be put in one list or the
    other, or a computed weight could validate its own conversion."""
    from lsms_library.derivations import derivation_records
    from lsms_library.paths import countries_root
    keys = set()
    for path in countries_root().glob('*/_/derivations.yml'):
        for key, rec in derivation_records(path.parent.parent.name).items():
            if '::crop_disposition::' in key and 'Quantity_kg' in rec.columns:
                if not key.startswith('::'):         # the valuation's own: KgSource says so
                    keys.add(key)
    assert keys == set(V.DERIVED_SALE_KG_KEYS) | set(V.REPORTED_SALE_KG_KEYS)
    assert not set(V.DERIVED_SALE_KG_KEYS) & set(V.REPORTED_SALE_KG_KEYS)


def test_a_weight_nobody_has_classified_is_not_compared(monkeypatch):
    """At run time an unlisted key is read as computed, the safer way round."""
    df = frame([sale('a', 2.0, 'Kg', 2.0)], Derivation=[OWN])
    assert V.sale_kg_check(df, country='Burkina_Faso')['comparison'].tolist() == ['compared']
    monkeypatch.setattr(V, 'REPORTED_SALE_KG_KEYS', ())
    out = V.sale_kg_check(df, country='Burkina_Faso')
    assert out['comparison'].tolist() == ['derived_weight'] and out['weight_derived'].all()


@pytest.mark.requires_s3
def test_the_issues_counts_on_the_served_frames():
    """AgWelfare's count on the issue: of the 2021-22 sales in kilograms, 7 of
    242 in Burkina Faso differ by more than ten times (5 above, 2 below) and
    230 are within two; in Mali 0 of 495 differ and all are within two."""
    import lsms_library as ll
    with held('crop_disposition'):
        df = ll.Feature('crop_disposition')(['Burkina_Faso', 'Mali'])
    before = df.copy(deep=True)
    out = V.sale_kg_check(df)
    pd.testing.assert_frame_equal(df, before)
    summary = out.attrs[V.SALE_KG_ATTRS_KEY]
    bf, mali = (summary[c][W]['kilograms'] for c in ('Burkina_Faso', 'Mali'))
    assert bf['comparison']['compared'] == 242
    assert (bf['ratio']['above_10'], bf['ratio']['below_0.1'], bf['ratio']['0.5_to_2']) == (5, 2, 230)
    assert mali['comparison']['compared'] == 495 and mali['ratio'] == {'0.5_to_2': 495}
    derived = out['weight_derived']
    assert derived.sum() == 4 and out.loc[derived, 'kg_ratio'].isna().all()   # the plate fills
