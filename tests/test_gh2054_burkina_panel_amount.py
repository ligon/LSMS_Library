"""Amount-code evidence and the scope of Burkina Faso's #2054 correction."""
import importlib.util

import numpy as np
import pandas as pd
import pytest

from lsms_library import ehcvm
from lsms_library.local_tools import get_dataframe
from lsms_library.paths import countries_root


ROOT = countries_root() / 'Burkina_Faso' / '2021-22'


@pytest.fixture
def mapping():
    spec = importlib.util.spec_from_file_location(
        'bfa_2021_amounts', ROOT / '_' / 'mapping.py')
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def _wide():
    bills = [9999., 9998., 10_000., np.nextafter(9999., 0.),
             np.nextafter(9999., np.inf), 0., np.nan, 9999., 6666., 9999.]
    # First and second records have the same served key. A mask applied
    # by collapsed item or by derived amount would discard valid answers.
    ids = ['same', 'same', 'ten', 'low', 'high', 'zero', 'blank', 'none',
           'legit', 'CS_a']
    idx = pd.MultiIndex.from_arrays(
        [['2021-22'] * len(ids), ['a'] * len(ids), [1] * len(ids),
         ids, ['Food'] * len(ids), ['Kg'] * len(ids)],
        names=['t', 'v', 'visit', 'i', 'j', 'u'])
    return pd.DataFrame({
        'Quantity': [6., 6., 9999., 3., 3., 3., 3., 2., 4.5, 3.],
        'Produced': [1., 0., 0., 0., 0., 0., 0., 2., 0., 0.],
        'GiftQuantity': [2., 0., 0., 0., 0., 0., 0., 0., 0., 0.],
        'ConsumptionUnitCode': 100, 'ConsumptionUnitSize': 1,
        'LastPurchaseUnitCode': 100, 'LastPurchaseUnitSize': 1,
        'LastPurchaseQuantity': 3., 'LastPurchaseValue': bills,
    }, index=idx)


def test_only_exact_panel_bills_are_decoded():
    """GH #1983: the panel's exact 9,999 bills are decoded at the read, by
    Burkina_Faso/_/missing_codes.yml.  No neighbour, no cross-section bill."""
    from lsms_library import missing_codes as mc
    mc._load_country.cache_clear()
    bills = _wide().reset_index()['LastPurchaseValue'].rename('s07bq08').to_frame()
    out, _, reports = mc.decode(bills, 'Burkina_Faso', '2021-22/Data/Panel/s07b_me_bfa2021.dta')
    assert out.s07bq08.isna().tolist() == [True, False, False, False, False, False, True,
                                           True, False, True]
    assert [(r['code'], r['cells'], r['tier']) for r in reports] == [(9999, 3, 'B')]
    cross, _, none = mc.decode(bills, 'Burkina_Faso',
                               '2021-22/Data/Cross_Section/s07b_me_bfa2021.dta')
    assert cross is bills and none == []


def test_the_hook_prices_a_decoded_bill_as_missing(mapping, monkeypatch):
    wide = _wide()
    wide['LastPurchaseValue'] = wide.LastPurchaseValue.mask(
        wide.LastPurchaseValue.eq(9999) & ~wide.index.get_level_values('i').isin(['CS_a']))
    before = wide.copy(deep=True)
    panel = wide.iloc[:-1]
    cross = wide.iloc[[-1]]
    checks = []

    def factors(frame, country, wave, decode=None):
        pd.testing.assert_frame_equal(frame, panel, check_exact=True)
        checks.append('shared')
        return np.ones(len(frame))

    def mirror(frame, source, report=True):
        cs = source == mapping.CROSS_SECTION_S07B
        pd.testing.assert_frame_equal(frame, cross if cs else panel, check_exact=True)
        checks.append('cross' if cs else 'mirror')
        return np.ones(len(frame))

    monkeypatch.setattr(ehcvm, '_nsu_factor', factors)
    monkeypatch.setattr(mapping, '_unit_weight_factor', mirror)
    result = mapping.food_acquired(wide)
    pd.testing.assert_frame_equal(wide, before, check_exact=True)
    assert checks == ['shared', 'mirror', 'cross']
    monkeypatch.setattr(ehcvm, '_nsu_factor',
                        lambda frame, *a, **kw: np.ones(len(frame)))
    reference = pd.concat([
        ehcvm.food_acquired_with_unit_weights(
            chunk, mapping.FOOD_ACQUIRED_DERIVATION, wave='2021-22')
        for chunk in (panel, cross)])
    pd.testing.assert_frame_equal(
        result, mapping.add_visit_level(reference, visit=1), check_exact=True)
    purchases = result.xs('purchased', level='s')
    twins = purchases.xs('same', level='i')
    assert twins.Quantity.tolist() == [3., 6.]
    assert twins.Expenditure.isna().tolist() == [True, False]
    assert twins.Expenditure.sum() == 2 * 9998
    assert purchases.xs('CS_a', level='i').Expenditure.item() == 9999
    assert purchases.xs('ten', level='i').Quantity.item() == 9999
    assert purchases.xs('zero', level='i').Expenditure.item() == 0
    assert purchases.xs('blank', level='i').Expenditure.isna().all()
    assert result.xs('inkind', level='s').Quantity.item() == 2


@pytest.mark.requires_s3
def test_two_bills_are_the_only_unmatched_annual_purchases():
    """Source diagnostic by numeric code, before any label or item collapse.

    The source amount is available in the native reader. Neither code has an
    annual purchase. The stricter label comparison is in the country notes.
    """
    def read(component, name):
        return get_dataframe(ROOT / 'Data' / component / name, convert_categoricals=False,
                             missing_codes=False)

    panel = read('Panel', 's07b_me_bfa2021.dta')
    bills = panel.loc[panel.s07bq08.gt(0)].copy()
    sentinel = bills.s07bq08.eq(9999)
    assert len(bills) == 50_270 and sentinel.sum() == 2
    assert sentinel.equals(bills.s07bq08.mod(5).ne(0))
    assert not read('Cross_Section', 's07b_me_bfa2021.dta').s07bq08.eq(9999).any()
    q = (bills.s07bq03a - bills.s07bq04.fillna(0) - bills.s07bq05.fillna(0)).clip(lower=0)
    amount = ehcvm.derive_ehcvm_purchase_value(
        q, bills.s07bq03b, bills.s07bq03c, bills.s07bq07a,
        bills.s07bq07b, bills.s07bq07c, bills.s07bq08)
    assert np.sum(amount[sentinel.to_numpy()]) == pytest.approx(4799.52)
    annual = read('Panel', 'ehcvm_conso_bfa2021.dta')
    keys = ['grappe', 'menage', 'vague', 'codpr']
    priced = bills.loc[amount > 0].rename(columns={'s07bq01': 'codpr'})
    matched = priced.merge(annual.loc[annual.modep.eq(1), keys + ['depan']],
                           how='left', on=keys, validate='1:1')
    assert len(matched) == 45_877
    assert matched.depan.isna().equals(matched.s07bq08.eq(9999))
    assert matched.depan.notna().sum() == 45_875
