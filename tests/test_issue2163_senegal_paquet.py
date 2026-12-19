"""Senegal unit code 129 is one unit, plain ``paquet``, in both waves (issue 2163).

Ruling @ligon 2026-12-18: the "(250 g)" in code 129's label is a defect, not a stated
weight.  Code 129 only; codes 113 and 999 stay undecided.

* 2018-19 labels code 129 twice, without code prefixes: ``paquet`` in ``s07bq03b``
  (consumption) and ``paquet (250 g)`` in ``s07bq07b`` (last purchase).
  ``ehcvm.unit_match`` compares folded labels, so those purchases were served
  ``Expenditure`` NA.  The wave's ``LastPurchaseUnitCode`` formatter puts
  ``s07bq07b`` on ``s07bq03b``'s spelling, as Burkina Faso 2021-22 does (issue 1965).
* 2021-22 labels carry the code (``129. paquet (250 g)`` / ``129. Paquet``), so the
  purchases were already valued; but ``u`` was served ``Paquet (250 g) (<Size>)``.
  Senegal's ``u`` table now serves ``129. paquet (250 g)`` as ``Paquet``, so
  ``ehcvm.carry_unit_size`` composes ``Paquet (<Size>)``, 2018-19's label.
"""
import importlib.util

import numpy as np
import pandas as pd
import pytest

from lsms_library import ehcvm
from lsms_library.paths import countries_root


ROOT = countries_root() / 'Senegal'
#: 2018-19 source rows whose unit and size CODES agree and whose labels did not match
#: before the formatter: all code 129 (measured 2026-12-18, s07b_me_sen2018.dta).
GAINED = 5_812
#: Code-equal rows the formatter leaves unmatched, by ruling (codes 113 and 999).
LEFT_ALONE = {113: 550, 999: 12}


def _load(wave):
    spec = importlib.util.spec_from_file_location(
        f'sen_{wave.replace("-", "_")}_mapping_2163', ROOT / wave / '_' / 'mapping.py')
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


@pytest.fixture(scope='module')
def mapping():
    return _load('2018-19')


# ---------------------------------------------------------------------------
# data-free
# ---------------------------------------------------------------------------

def test_the_two_spellings_of_code_129_are_one_unit(mapping):
    fmt = mapping.LastPurchaseUnitCode
    assert fmt('paquet (250 g)') == 'paquet'
    # Every other value passes through unchanged, missing ones included.
    for value in ('paquet', 'paquet (1 kg)', 'Bouteilles', 'bouteille de moins de 50 cl',
                  'Kg', '', None, np.nan, 129, 999.0):
        out = fmt(value)
        assert out is value or (pd.isna(out) and pd.isna(value))

    size = ['Petit', 'Moyen', 'Grand', 'Taille unique']
    consumed, bought = ['paquet'] * 4, ['paquet (250 g)'] * 4
    assert not ehcvm.unit_match(consumed, size, bought, size).any()
    assert ehcvm.unit_match(consumed, size, [fmt(b) for b in bought], size).all()
    # Still a different container in a different size.
    assert not ehcvm.unit_match(['paquet'], ['Petit'], [fmt('paquet (250 g)')], ['Grand']).any()


def test_codes_113_and_999_are_left_as_they_are(mapping):
    """The ruling covers code 129 only."""
    fmt = mapping.LastPurchaseUnitCode
    assert set(mapping._PURCHASE_UNIT_AS_CONSUMPTION_UNIT) == {'paquet (250 g)'}
    assert not ehcvm.unit_match(['Bouteilles'], ['Petit'],
                                [fmt('bouteille de moins de 50 cl')], ['Petit']).any()
    # Code 999 has no s07bq07b label and arrives as its number.
    assert not ehcvm.unit_match(['paquet (1 kg)'], ['Taille unique'],
                                [fmt(999.0)], ['Taille unique']).any()


def test_the_formatter_is_wired_to_the_last_purchase_unit(mapping):
    """``Wave.column_mapping`` applies a mapping.py function named like a myvar."""
    import yaml
    spec = yaml.safe_load((ROOT / '2018-19' / '_' / 'data_info.yml').read_text(encoding='utf-8'))
    assert spec['food_acquired']['myvars']['LastPurchaseUnitCode'] == 's07bq07b'
    assert callable(getattr(mapping, 'LastPurchaseUnitCode', None))
    # 2021-22's labels carry the code, and unit_match reads it: no formatter needed.
    assert not hasattr(_load('2021-22'), 'LastPurchaseUnitCode')
    assert ehcvm.unit_match(['129. paquet (250 g)'], ['1. Petit'],
                            ['129. Paquet'], ['1. Petit']).all()


def test_both_waves_serve_code_129_as_plain_paquet():
    """2018-19's raw ``paquet`` and 2021-22's raw ``129. paquet (250 g)`` serve one label."""
    served = ehcvm.served_unit_labels('Senegal', ['paquet', '129. paquet (250 g)',
                                                  'paquet (1 kg)', '999. Paquet (1 Kg)'])
    assert list(served) == ['Paquet', 'Paquet', 'Paquet (1 kg)', 'Paquet (1 kg)']
    # The sized form carry_unit_size composes is the same in both waves.
    assert ehcvm.sized_unit(served[1], '1. Petit') == ehcvm.sized_unit(served[0], 'Petit') \
        == 'Paquet (Petit)'
    # The served label states no mass, so nothing reads 250 g from it.
    assert np.isnan(ehcvm._stated_kg(served[1]))
    from lsms_library.transformations import _parse_explicit_metric
    assert _parse_explicit_metric('Paquet (Petit)') is None


def test_the_u_table_changes_one_cell_and_no_key():
    """The crosswalk is keyed on mojibake (CONTENTS.org); the fix touches no key."""
    import lsms_library as ll
    u = ll.Country('Senegal').categorical_mapping['u']
    key = [c for c in u.columns if c != 'Preferred Label'][0]
    rows = u[u[key].astype(str).str.contains('paquet', case=False)]
    assert dict(zip(rows[key], rows['Preferred Label'])) == {
        '129. paquet (250 g)': 'Paquet', '999. Paquet (1 Kg)': 'Paquet (1 kg)',
        'paquet': 'Paquet', 'paquet (1 kg)': 'Paquet (1 kg)'}
    # And no other code is served a paquet label: only code 129's two spellings serve
    # `Paquet`, only code 999's serve `Paquet (1 kg)` (review of PR 2164, 2026-12-18).
    served = u['Preferred Label'].astype(str)
    paquet = u.loc[served.str.match(r'^Paquet\b'), key].astype(str)
    assert sorted(paquet) == ['129. paquet (250 g)', '999. Paquet (1 Kg)', 'paquet', 'paquet (1 kg)']


# ---------------------------------------------------------------------------
# on the held source files
# ---------------------------------------------------------------------------

def _codes_and_labels(wave, name):
    from lsms_library.local_tools import get_dataframe
    path = ROOT / wave / 'Data' / name
    return (get_dataframe(path, convert_categoricals=False), get_dataframe(path),
            get_dataframe(path, categories_only=True))


@pytest.mark.requires_s3
def test_formatted_labels_agree_with_the_codes_except_the_two_left_alone(mapping):
    """2018-19: the formatter gains exactly the code-129 rows and nothing else."""
    codes, labels, _ = _codes_and_labels('2018-19', 's07b_me_sen2018.dta')
    assert len(labels) == len(codes)
    cols = ['s07bq03b', 's07bq03c', 's07bq07b', 's07bq07c']
    c = {k: pd.to_numeric(codes[k], errors='coerce').to_numpy(dtype=float) for k in cols}
    with np.errstate(invalid='ignore'):
        by_code = (c['s07bq03b'] == c['s07bq07b']) & (c['s07bq03c'] == c['s07bq07c'])
    raw = ehcvm.unit_match(labels['s07bq03b'], labels['s07bq03c'],
                           labels['s07bq07b'], labels['s07bq07c']).to_numpy()
    formatted = ehcvm.unit_match(labels['s07bq03b'], labels['s07bq03c'],
                                 labels['s07bq07b'].map(mapping.LastPurchaseUnitCode),
                                 labels['s07bq07c']).to_numpy()
    gained = formatted & ~raw
    assert int(gained.sum()) == GAINED
    assert set(c['s07bq07b'][gained]) == {129.0}
    assert not (raw & ~formatted).any()
    assert not (formatted & ~by_code).any()
    residual = by_code & ~formatted
    assert pd.Series(c['s07bq07b'][residual]).astype(int).value_counts().to_dict() == LEFT_ALONE


@pytest.mark.requires_s3
def test_each_label_names_code_129_alone():
    """So a label-keyed formatter and a label-keyed table cell act on code 129 only."""
    for wave, name in (('2018-19', 's07b_me_sen2018.dta'), ('2021-22', 's07b_me_sen2021.dta')):
        _, _, cats = _codes_and_labels(wave, name)
        # s07bq03b is the variable served as `u`: no other code serves `Paquet`.
        labs = list(cats['s07bq03b'].values())
        served = dict(zip(labs, ehcvm.served_unit_labels('Senegal', labs)))
        paquet = sorted(int(code) for code, lab in cats['s07bq03b'].items()
                        if served[lab] == 'Paquet')
        assert paquet == [129], (wave, paquet)
    _, _, cats = _codes_and_labels('2018-19', 's07b_me_sen2018.dta')
    assert [k for k, v in cats['s07bq07b'].items() if v == 'paquet (250 g)'] == [129]
    _, _, cats = _codes_and_labels('2021-22', 's07b_me_sen2021.dta')
    # 2021-22's own last-purchase variable already calls code 129 plain `Paquet`.
    assert cats['s07bq03b'][129] == '129. paquet (250 g)'
    assert cats['s07bq07b'][129] == '129. Paquet'


# ---------------------------------------------------------------------------
# served (builds food_acquired)
# ---------------------------------------------------------------------------

@pytest.fixture(scope='module')
def food():
    import warnings
    import lsms_library as ll
    with warnings.catch_warnings():
        warnings.simplefilter('ignore')
        try:
            return ll.Country('Senegal').food_acquired()
        except Exception as e:                # pragma: no cover - no microdata
            pytest.skip(f'Senegal food_acquired not buildable here: {e}')


def _paquet(frame):
    u = frame.index.get_level_values('u').astype(str)
    return frame[u.str.match(r'^Paquet( \(250 g\))?( \([^)]*\))?$') & ~u.str.contains('1 kg')]


@pytest.mark.requires_s3
@pytest.mark.slow
def test_no_served_label_states_250_g(food):
    u = food.index.get_level_values('u').astype(str)
    assert not u.str.contains('250 g').any()


@pytest.mark.requires_s3
@pytest.mark.slow
def test_both_waves_serve_the_same_paquet_labels(food):
    labels = {t: set(_paquet(food.xs(t, level='t', drop_level=False))
                     .index.get_level_values('u').astype(str))
              for t in ('2018-19', '2021-22')}
    assert labels['2021-22'] and labels['2021-22'] <= labels['2018-19'], labels


@pytest.mark.requires_s3
@pytest.mark.slow
def test_2018_19_paquet_purchases_are_valued(food):
    """0 of 6,501 purchased paquet rows carried an amount before; 2021-22 values 5,527 of 5,756."""
    p = _paquet(food.xs('purchased', level='s', drop_level=False))
    t = p.index.get_level_values('t')
    old = p[t == '2018-19']['Expenditure']
    assert (len(old), int(old.notna().sum())) == (6_501, 5_790)
    assert float(old.sum()) == pytest.approx(4_846_122.38, rel=1e-6)
    new = p[t == '2021-22']['Expenditure']
    assert (len(new), int(new.notna().sum())) == (5_756, 5_527)


@pytest.mark.requires_s3
@pytest.mark.slow
def test_units_iu_reads_no_paquet_as_a_stated_weight():
    """Base read 5,954 2021-22 rows at 250 g (5,401 against the survey's table): now none."""
    import warnings
    import lsms_library as ll
    with warnings.catch_warnings():
        warnings.simplefilter('ignore')
        iu = ll.Country('Senegal').food_acquired(units='iu')
    p = _paquet(iu)
    rung = p['iu_rung'].astype(str)
    assert not rung.isin(['metric', 'metric_vs_survey_kg']).any(), rung.value_counts()
    assert int((rung == 'survey_kg').sum()) == 12_645
