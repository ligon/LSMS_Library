"""The BUILD-time half of the GH #1562 coping contract.

Rulings (``isa-decisions.org``, 2026-11-12 and 2026-11-13):

* EHCVM 2018-19 (Benin, Burkina, CIV, GNB, Mali, Niger, Senegal, Togo): the
  hooks write ``HowCopedSet`` from the ``s14q05__N`` grid and no position;
  CIV's hook lives in its wave ``mapping.py``; GNB's codes 18-25 follow the
  Portuguese questionnaire.
* EHCVM 2021-22 option 25: the inferred position is kept and registered.
* Nigeria: W1-W3 rank four (``HowCoped3``), W4 fills the set only, and
  ``shocks`` (and ``assets``, the same unpinned shape) is served once per wave.
* Liberia: forest products are not coping strategies.

Static tier only (synthetic frames, the YAML, the hooks); the served tables are
measured in the stream report and in the ``requires_s3`` tests at the bottom.
"""
from __future__ import annotations

import importlib.util
import re
import warnings

import numpy as np
import pandas as pd
import pytest

from lsms_library import ehcvm
from lsms_library.ehcvm import (
    COPING_SET_COLUMN, CopingGridError, coping_autre_rank_key, coping_set_from_grid,
    derive_coping_autre_rank,
)
from lsms_library.paths import countries_root
from lsms_library.yaml_utils import load_yaml

ROOT = countries_root()
EHCVM_2018 = {'Benin': '2018-19', 'Burkina_Faso': '2018-19', 'CotedIvoire': '2018-19',
              'Guinea-Bissau': '2018-19', 'Mali': '2018-19', 'Niger': '2018-19',
              'Senegal': '2018-19', 'Togo': '2018'}
#: GH #1917: these countries' hooks also apply the occurrence rule, which reads the
#: occurrence answer (``Experienced``).
OCCURRENCE_RULE = {'Niger', 'Mali', 'Burkina_Faso', 'Togo', 'Benin', 'Guinea-Bissau',
                   'Senegal', 'CotedIvoire'}


def _module(country, wave, name='mapping.py'):
    path = ROOT / country / wave / '_' / name
    spec = importlib.util.spec_from_file_location(f'gh1562_{country}_{wave}_{name}', path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


# --------------------------------------------------------------- the 2018-19 grid

LABELS = {1: 'a', 2: 'b', 25: 'z', 26: 'Aucune stratégie'}


def _grid(**cols):
    return pd.DataFrame({f'Cope{k}': v for k, v in cols.items()},
                        index=pd.Index(range(len(next(iter(cols.values())))), name='row'))


def test_positive_values_are_chosen_zero_is_not_na_is_not_asked():
    df = _grid(**{'1': [1, 0, 3, np.nan, 0], '2': [3, 0, 1, np.nan, 2],
                  '26': [0, 1, 0, np.nan, 0]})
    df['Other'] = 7
    out = coping_set_from_grid(df, LABELS, country='X')
    assert out[COPING_SET_COLUMN].tolist() == ['a+b', 'Aucune stratégie', 'a+b', pd.NA, 'b']
    assert list(out.columns) == ['Other', 'HowCoped0', 'HowCoped1', 'HowCoped2', COPING_SET_COLUMN]
    assert out[['HowCoped0', 'HowCoped1', 'HowCoped2']].isna().all().all()
    assert str(out[COPING_SET_COLUMN].dtype) == 'string'


@pytest.mark.parametrize('value', [4, -1, 0.5, 'Oui'])
def test_a_value_outside_the_reading_is_refused(value):
    df = _grid(**{'1': [1, value]})
    with pytest.raises(CopingGridError):
        coping_set_from_grid(df, LABELS, country='X')
    assert not issubclass(CopingGridError, (ValueError, KeyError, RuntimeError))


def test_a_chosen_code_without_a_label_is_refused():
    with pytest.raises(CopingGridError, match='no label'):
        coping_set_from_grid(_grid(**{'7': [1]}), LABELS, country='X')


def test_an_unchosen_code_without_a_label_is_fine():
    out = coping_set_from_grid(_grid(**{'1': [1], '7': [0]}), LABELS, country='X')
    assert out[COPING_SET_COLUMN].tolist() == ['a']


def test_a_label_with_the_separator_is_refused():
    with pytest.raises(CopingGridError, match='separator'):
        coping_set_from_grid(_grid(**{'1': [1]}), {1: 'a+b'}, country='X')


@pytest.mark.parametrize('country', EHCVM_2018)
def test_every_2018_hook_writes_the_set_and_na_positions(country):
    module = _module(country, EHCVM_2018[country])
    n = max(module.COPING_LABELS)
    frame = pd.DataFrame({f'Cope{k}': [0, 0] for k in range(1, n + 1)})
    frame.loc[0, 'Cope1'] = 1
    frame.loc[0, 'Cope2'] = 3
    if country in ('Benin', 'Togo', 'Burkina_Faso', 'Mali', 'Senegal'):
        # the per-vague 14.04 layout (GH #1556 / #1561): vague 1, f blank
        frame = frame.assign(vague=[1, 1], AffectedFoodStock=[True, False],
                             StockVague2=[np.nan, np.nan], PurchasesVague2=[np.nan, np.nan],
                             AffectedConsumption=[np.nan, np.nan])
    if country in OCCURRENCE_RULE:
        frame['Experienced'] = 'Oui'
    out = module.shocks(frame)
    positions = [c for c in out if str(c).startswith('HowCoped') and c != COPING_SET_COLUMN]
    assert positions == ['HowCoped0', 'HowCoped1', 'HowCoped2']
    assert out[positions].isna().all().all()
    assert not [c for c in out if str(c).startswith('Cope')]
    lab = module.COPING_LABELS
    assert out[COPING_SET_COLUMN].iloc[0] == '+'.join(sorted({lab[1], lab[2]}))
    assert pd.isna(out[COPING_SET_COLUMN].iloc[1])


def test_civ_2018_hook_lives_in_its_wave_module():
    """Audit §5: in the country module every edit re-warmed all 126 CIV wave hashes."""
    src = (ROOT / 'CotedIvoire' / '_' / 'cotedivoire.py').read_text(encoding='utf-8')
    assert 'def shocks(' not in src and '_COPING_LABELS' not in src
    module = _module('CotedIvoire', '2018-19')
    assert callable(module.shocks) and len(module.COPING_LABELS) == 26


# --------------------------------------------------------------- GNB 18-25

GNB_PORTUGUESE = {  # gnb_ehcvm1_qnr_household_excel_vague1.xlsx, S14_Chocs, column N
    18: 'Vente du stock de vivres',                   # 18. Venda das existencias de provisoes
    19: 'Pratique plus importante des activités de pêche',  # 19. ... atividades de pesca
    20: 'Vente de bétail',                            # 20. Venda de gado
    21: "Confiage des enfants à d'autres ménages",    # 21. Confiar os filhos a outros agregados
    22: 'Engagé dans des activités spirituelles',     # 22. Praticante de atividades espirituais
    25: 'Aucune stratégie',                           # 25. Nenhuma estrategia
}


def test_gnb_codes_follow_the_portuguese_questionnaire():
    labels = _module('Guinea-Bissau', '2018-19').COPING_LABELS
    for code, label in GNB_PORTUGUESE.items():
        assert labels[code] == label, code
    assert 'Louer/mettre ses terres en gages' not in labels.values()
    assert max(labels) == 25 and len(labels) == 25
    # the other EHCVM countries keep the French template's 26 codes
    benin = _module('Benin', '2018-19').COPING_LABELS
    assert all(labels[k] == benin[k] for k in range(1, 18))


def test_gnb_positions_are_required_and_the_set_declared():
    """2021-22 ranks the strategies, so GNB's positions are required, as every other
    EHCVM country's: 2018-19's empty positions warn per wave (coping red team F5;
    the 'optional: true' they carried while 2018-19 was the only wave is removed)."""
    shocks = load_yaml(ROOT / 'Guinea-Bissau' / '_' / 'data_scheme.yml')['Data Scheme']['shocks']
    for k in range(3):
        assert shocks[f'HowCoped{k}'] == 'str', k
    assert shocks['HowCopedSet'] == 'str'


# --------------------------------------------------------------- 2021-22 option 25

@pytest.mark.parametrize('held,rank', [(set(), 1), ({1}, 2), ({2}, 1), ({1, 3}, 2), ({1, 2}, 3)])
def test_option_25_takes_the_least_rank_no_other_holds(held, rank):
    assert derive_coping_autre_rank(held) == rank


FIRST, SECOND, THIRD = 'Première stratégie', 'Deuxième strategie', 'Troisième stratégie'


@pytest.mark.parametrize('country', ['Benin', 'Niger', 'Guinea-Bissau', 'Togo', 'Senegal'])
def test_option_25_beside_a_ranked_strategy_carries_the_key(country):
    module = _module(country, '2021-22')
    rows = [{'Cope1': FIRST, 'Cope25': 'Oui'},    # beside: inferred, keyed
            {'Cope25': 'Oui'},                    # alone: not in doubt, no key
            {'Cope1': SECOND, 'Cope25': 'Oui'},   # the lone Deuxieme: 25 is served first
            {'Cope1': FIRST}]                     # no option 25
    frame = pd.DataFrame([{**{f'Cope{n}': 'Non' for n in (1, 2, 25, 26)}, **r} for r in rows])
    if country in OCCURRENCE_RULE:
        frame['Experienced'] = 'Oui'
    out = module.shocks(frame)
    key = coping_autre_rank_key(country)
    assert out['Derivation'].tolist() == [key, pd.NA, key, pd.NA]
    lab = module.COPING_LABELS
    assert out['HowCoped0'].tolist() == [lab[1], lab[25], lab[25], lab[1]]


@pytest.mark.parametrize('country', ['Togo', 'Senegal'])
def test_no_keyed_row_writes_no_derivation_column(country):
    """Togo and Senegal write Derivation only where a row carries the key, as Mali
    does: a column NA on every row fails the all-null checks (PR #2172 review)."""
    module = _module(country, '2021-22')
    rows = [{'Cope25': 'Oui'},                    # alone: not in doubt, no key
            {'Cope1': FIRST},                     # no option 25
            {'Cope1': FIRST, 'Cope2': SECOND}]
    frame = pd.DataFrame([{**{f'Cope{n}': 'Non' for n in (1, 2, 25, 26)}, **r} for r in rows])
    frame['Experienced'] = 'Oui'
    out = module.shocks(frame)
    assert 'Derivation' not in out.columns
    assert 'Derivation' not in module.shocks(frame.iloc[:0].copy()).columns


@pytest.mark.parametrize('country', ['Benin', 'Niger', 'Guinea-Bissau', 'Mali', 'Togo',
                                     'Senegal', 'CotedIvoire'])
def test_option_25_is_registered(country):
    from lsms_library.derivations import records_for, resolve_callable
    recs = records_for(country, 'shocks')
    key = coping_autre_rank_key(country)
    assert key in recs
    rec = recs[key]
    assert rec.function == 'lsms_library.ehcvm:derive_coping_autre_rank'
    assert callable(resolve_callable(rec.inputs))
    assert [str(w) for w in rec.waves] == ['2021-22']


def test_mali_option_25_keeps_physical_slots_and_traces_only_served_inferences(monkeypatch):
    from lsms_library import Country, local_tools

    # Exercise every occupied subset of the three physical ranks, and also
    # unchosen, missing and unasked code 25 alongside real reported ranks.
    rows = [
        ({}, 'Oui', [25, None, None], False),
        ({1: FIRST}, 'Oui', [1, 25, None], True),
        ({2: SECOND}, 'Oui', [25, 2, None], True),
        ({3: THIRD}, 'Oui', [25, None, 3], True),
        ({1: FIRST, 2: SECOND}, 'Oui', [1, 2, 25], True),
        ({1: FIRST, 3: THIRD}, 'Oui', [1, 25, 3], True),
        ({2: SECOND, 3: THIRD}, 'Oui', [25, 2, 3], True),
        ({1: FIRST, 2: SECOND, 3: THIRD}, 'Oui', [1, 2, 3], False),
        ({3: THIRD}, 'Non', [None, None, 3], False),
        ({2: SECOND}, pd.NA, [None, 2, None], False),
        ({}, 'Non', [None, None, None], False),
    ]
    names = [f's14bq05__{n}' for n in range(1, 27)]
    raw = pd.DataFrame('Non', index=range(len(rows)), columns=names)
    for i, (ranked, answer, _, _) in enumerate(rows):
        for code, rank in ranked.items():
            raw.at[i, f's14bq05__{code}'] = rank
        raw.at[i, 's14bq05__25'] = answer
    module = _module('Mali', '2021-22')
    mapped = raw.set_axis([f'Cope{n}' for n in range(1, 27)], axis='columns').assign(
        Experienced='Oui')  # GH #1917: the occurrence rule reads it
    served = module.shocks(mapped.copy())
    key = coping_autre_rank_key('Mali')
    assert served['Derivation'].tolist() == [
        key if stamped else pd.NA for _, _, _, stamped in rows
    ]
    actual = served[[f'HowCoped{k}' for k in range(3)]].astype(object)
    assert actual.where(actual.notna(), None).values.tolist() == [
        [module.COPING_LABELS[code] if code is not None else None for code in slots]
        for _, _, slots, _ in rows
    ]
    assert 'Derivation' not in module.shocks(mapped.iloc[[0, 7, 8, 9, 10]].copy())
    assert 'Derivation' not in module.shocks(mapped.drop(columns='Cope25'))
    assert 'Derivation' not in module.shocks(mapped.iloc[:0].copy())

    native = raw.assign(grappe=99999, menage=range(1, len(rows) + 1), s14bq01='Test shock')
    accesses = []

    def source(fn, **kwargs):
        assert str(fn).endswith('/Mali/2021-22/Data/s14b_me_mli2021.dta')
        accesses.append(fn)
        return native.copy()

    monkeypatch.setattr(local_tools, 'get_dataframe', source)
    country = Country('Mali')
    country._panel_ids_attempted = True
    country._updated_ids_cache = {'2021-22': {'EHCVM21_99999002': 'test-canonical'}}
    trace = country.derivation_inputs(key)
    expected = raw.iloc[1:7].copy()
    expected.index = pd.MultiIndex.from_tuples(
        [('2021-22', 'test-canonical' if j == 2 else f'EHCVM21_999990{j:02d}', 'Test shock')
         for j in range(2, 8)],
        names=['t', 'i', 'Shock'],
    )
    pd.testing.assert_frame_equal(trace, expected)
    with pytest.raises(ValueError, match='scoped to 2021-22'):
        country.derivation_inputs(key, wave='2018-19')
    assert len(accesses) == 1


def test_derivation_is_declared_under_shocks():
    canon = load_yaml(ROOT.parent / 'data_info.yml')['Columns']['shocks']
    for col in ('Derivation', 'HowCopedSet', 'HowCoped3'):
        assert canon[col].get('optional') is True, col


# --------------------------------------------------------------- Nigeria

NIGERIA = {'2010-11': ('2010Q3', '2011Q1'), '2012-13': ('2012Q3', '2013Q1'),
           '2015-16': ('2015Q3', '2016Q1'), '2018-19': ('2018Q3', '2019Q1')}
#: GH #1917 wired W5's post-harvest Section 12 the same way (no assets block).
NIGERIA_SHOCKS = {**NIGERIA, '2023-24': ('2023Q3', '2024Q1')}


def _pinned(block):
    """The t each listed file is pinned to."""
    files = block['file']
    assert isinstance(files, list), block
    return [next(iter(f.values()))['t'] for f in files]


@pytest.mark.parametrize('wave', NIGERIA_SHOCKS)
def test_nigeria_shocks_is_served_once_under_the_post_harvest_quarter(wave):
    info = load_yaml(ROOT / 'Nigeria' / wave / '_' / 'data_info.yml')
    pp, ph = NIGERIA_SHOCKS[wave]
    assert _pinned(info['shocks']) == [ph]
    assert 't' in info['shocks']['idxvars']
    # the same shape as the individual_education pin it follows (that block may
    # also list the post-planting file, #1713, so test membership, not position)
    assert ph in _pinned(info['individual_education'])


@pytest.mark.parametrize('wave', NIGERIA)
def test_nigeria_assets_is_served_once_under_the_post_planting_quarter(wave):
    info = load_yaml(ROOT / 'Nigeria' / wave / '_' / 'data_info.yml')
    pp, _ = NIGERIA[wave]
    block = info['assets']
    subs = [block[name] for name in block['dfs']] if 'dfs' in block else [block]
    for sub in subs:
        assert _pinned(sub) == [pp]
        assert 't' in sub['idxvars']


@pytest.mark.parametrize('wave', ['2010-11', '2012-13', '2015-16'])
def test_nigeria_w1_w3_rank_four(wave):
    myvars = load_yaml(ROOT / 'Nigeria' / wave / '_' / 'data_info.yml')['shocks']['myvars']
    assert [myvars[f'HowCoped{k}'] for k in range(4)] == [f's15aq5{x}' for x in 'abcd']


def test_nigeria_w4_fills_the_set_only():
    myvars = load_yaml(ROOT / 'Nigeria' / '2018-19' / '_' / 'data_info.yml')['shocks']['myvars']
    assert not [k for k in myvars if k.startswith('HowCoped')]
    assert [myvars[f'Cope{k}'] for k in range(1, 5)] == [f's15aq7_{k}' for k in range(1, 5)]
    module = _module('Nigeria', '2018-19')
    # GH #1917: the hook now also applies the occurrence rule, so the frame
    # carries the screen (s15aq1 -> Experienced; every row a Yes here, so the
    # third, with no coping answer, is kept) and the output gains Rank.
    frame = pd.DataFrame({'Cope1': pd.Categorical(['21. DID NOTHING', '16. RELIED ON SAVINGS', np.nan]),
                          'Cope2': [np.nan, '1. SALE OF LIVESTOCK', np.nan],
                          'Cope3': [np.nan, '16. RELIED ON SAVINGS', np.nan],
                          'Cope4': [np.nan, '12. DELAYED PAYMENT OBLIGATIONS', np.nan],
                          'Experienced': ['1. YES'] * 3})
    out = module.shocks(frame)
    assert list(out.columns) == ['Experienced', 'HowCoped0', 'HowCoped1', 'HowCoped2',
                                 COPING_SET_COLUMN, 'Rank']
    assert out['Experienced'].tolist() == [True, True, True] and out['Rank'].isna().all()
    assert out[['HowCoped0', 'HowCoped1', 'HowCoped2']].isna().all().all()
    assert out[COPING_SET_COLUMN].tolist() == [
        '21. DID NOTHING',
        '1. SALE OF LIVESTOCK+12. DELAYED PAYMENT OBLIGATIONS+16. RELIED ON SAVINGS',
        pd.NA]


# --------------------------------------------------------------- Liberia

def test_liberia_forest_products_are_not_coping_strategies():
    myvars = load_yaml(ROOT / 'Liberia' / '2018-19' / '_' / 'data_info.yml')['shocks']['myvars']
    assert not [k for k in myvars if k.startswith('HowCoped')]
    assert [myvars[f'ForestProduct{k}'] for k in range(3)] == ['S17_5_A', 'S17_5_B', 'S17_5_C']
    module = _module('Liberia', '2018-19')
    frame = pd.DataFrame({'Experienced': [True, True, False],
                          'ForestProduct0': ['bamboo', 'fish', 'honey'],
                          'ForestProduct1': ['no other product', 'honey', 'fish'],
                          'ForestProduct2': ['no other product', 'no other product', 'x']})
    out = module.shocks(frame)
    assert list(out.columns) == ['ForestProduct0', 'ForestProduct1', 'ForestProduct2']
    assert out['ForestProduct0'].tolist() == ['bamboo', 'fish']
    assert pd.isna(out['ForestProduct1'].iloc[0]) and out['ForestProduct1'].iloc[1] == 'honey'
    assert out['ForestProduct2'].isna().all()


# --------------------------------------------------------------- source tier

def _raw_grid(country, wave):
    from lsms_library.local_tools import get_dataframe
    rel = {'Togo': 'Data1/s14_me_tgo2018.dta', 'CotedIvoire': 'Data/Menage/s14_me_CIV2018.dta'}
    iso = {'Benin': 'ben', 'Burkina_Faso': 'bfa', 'Guinea-Bissau': 'gnb', 'Mali': 'mli',
           'Niger': 'ner', 'Senegal': 'sen'}
    path = ROOT / country / wave / (rel.get(country) or f'Data/s14_me_{iso[country]}2018.dta')
    return get_dataframe(str(path), convert_categoricals=False)


@pytest.mark.requires_s3
@pytest.mark.parametrize('country', EHCVM_2018)
def test_the_served_2018_sets_are_the_grid_positives(country, tmp_path, monkeypatch):
    """Oracle: an independent read of the raw grid (no hook imported for the
    counts).  The BUILT set (the parquet, before the read-time rules) has, per
    size, exactly as many rows as the raw file has rows with that many
    positive cells; and for every code k, exactly as many built sets contain
    code k's label as the raw column k has positive cells.  The served
    positions are all NA."""
    import lsms_library as ll
    from lsms_library.paths import data_root
    wave = EHCVM_2018[country]
    raw = _raw_grid(country, wave)
    cols = sorted((c for c in raw if re.fullmatch(r's14q05__\d+', c)), key=lambda c: int(c.split('__')[1]))
    grid = raw[cols].apply(pd.to_numeric, errors='coerce')
    positive = grid > 0
    n_pos = positive.sum(axis=1)
    expected_sizes = n_pos[n_pos > 0].value_counts().sort_index()
    # GH #2259: build into a private L2 data root (reusing module-level L1
    # _DVC_CACHE_DIR) so another xdist worker's single-wave shocks request
    # cannot overwrite var/shocks.parquet before we inspect it.
    private_root = tmp_path / 'data'
    try:
        with monkeypatch.context() as m:
            m.setenv('LSMS_DATA_DIR', str(private_root))
            data_root.cache_clear()
            with warnings.catch_warnings():
                warnings.simplefilter('ignore')
                served = ll.Country(country).shocks(waves=[wave])
            built = pd.read_parquet(data_root() / country / 'var' / 'shocks.parquet')
    finally:
        data_root.cache_clear()
    positions = [c for c in served if str(c).startswith('HowCoped') and c != COPING_SET_COLUMN]
    assert positions and served[positions].isna().all().all()
    built = built[built.index.get_level_values('t').astype(str) == wave][COPING_SET_COLUMN].dropna()
    members = built.str.split('+')
    sizes = members.str.len().value_counts().sort_index()
    pd.testing.assert_series_equal(sizes, expected_sizes, check_names=False, check_dtype=False)
    labels = _module(country, wave).COPING_LABELS
    for col in cols:
        code = int(col.split('__')[1])
        n_raw = int(positive[col].sum())
        n_built = int(members.apply(lambda m, lab=labels[code]: lab in m).sum())
        assert n_built == n_raw, (country, code, labels[code], n_built, n_raw)


# --------------------------------------------------------------- follow-ups (2026-11-13)

def test_nigeria_assets_age_and_value_stay_required():
    """Ruling "Pin + W1 NA columns" kept Age and Value required (no `optional:`).
    Since issue 1730 W1 wires them from its per-unit roster, and the NA-column
    hook (the former wave module `2010-11.py`) is gone: see
    tests/test_gh1730_nigeria_w1_assets.py."""
    assets = load_yaml(ROOT / 'Nigeria' / '_' / 'data_scheme.yml')['Data Scheme']['assets']
    assert assets['Age'] == 'float' and assets['Value'] == 'float'


@pytest.mark.requires_s3
@pytest.mark.parametrize('wave', ['2011Q1', '2013Q1', '2016Q1', '2019Q1'])
def test_a_post_harvest_assets_request_is_empty_with_its_columns(wave):
    """Cold or warm, the post-harvest quarter answers 0 rows with the declared
    columns (it raised cold, and gave 0 rows warm, before the W1 NA columns)."""
    import lsms_library as ll
    with warnings.catch_warnings():
        warnings.simplefilter('ignore')
        got = ll.Country('Nigeria').assets(waves=[wave])
    assert len(got) == 0 and {'Quantity', 'Age', 'Value'} <= set(got.columns)


@pytest.mark.requires_s3
def test_uganda_lone_nothing_else_is_served_as_did_nothing():
    """56 / 46 rows: code 40 first and alone is {Did nothing}, position and set.

    55 / 41 until GH #1917 served the Yes rows with no reported year (10 in
    2013-14, 36 in 2015-16); 1 and 5 of them answer code 40 alone."""
    import lsms_library as ll
    with warnings.catch_warnings():
        warnings.simplefilter('ignore')
        df = ll.Country('Uganda').shocks().reset_index()
    for wave, n in (('2013-14', 56), ('2015-16', 46)):
        g = df[df['t'] == wave]
        lone = g[(g['HowCoped0'] == 'Did nothing')]
        assert len(lone) == n, (wave, len(lone))
        assert (lone[COPING_SET_COLUMN] == 'Did nothing').all()
        assert lone[['HowCoped1', 'HowCoped2']].isna().all().all()
        assert not (g[['HowCoped0', 'HowCoped1', 'HowCoped2']] == 'Nothing else').any().any()


@pytest.mark.requires_s3
# nightly: the two countries with no keyed row (about 40 s each for the shocks
# build).  Per pull request the three countries that have keyed rows keep the
# join, and test_no_keyed_row_writes_no_derivation_column[Togo, Senegal] keeps
# the no-keyed-row behaviour of these two hooks on invented rows.
@pytest.mark.parametrize('country,n', [
    ('Benin', 13), ('Niger', 17), ('Guinea-Bissau', 3),
    pytest.param('Togo', 0, marks=pytest.mark.nightly),      # GH #1731: Togo's 26 are alone
    pytest.param('Senegal', 0, marks=pytest.mark.nightly)])  # and Senegal's 65
def test_option_25_key_sits_on_its_rows_and_joins_its_inputs(country, n):
    """2021-22: the option-25 key is on exactly the served rows that choose option 25
    beside a ranked strategy, and ``derivation_inputs`` -- which re-keys ``i``
    through ``updated_ids`` -- returns the same ``(t, i, Shock)`` rows.  Benin's
    2021-22 ids are walked since GH #1705, so this is the join coping red team F10
    asked to re-check after integration; GNB's stamp was added there (F5)."""
    import lsms_library as ll
    key = coping_autre_rank_key(country)
    with warnings.catch_warnings():
        warnings.simplefilter('ignore')
        c = ll.Country(country)
        df = c.shocks(waves=['2021-22'])
        inputs = c.derivation_inputs(key, wave='2021-22')

    def rows(frame):
        flat = frame.index.to_frame(index=False)[['t', 'i', 'Shock']].astype(str)
        return set(map(tuple, flat.to_numpy()))

    # Togo and Senegal write Derivation only where a row carries the key, as
    # Mali does (PR #2172 review): with none keyed the column is absent, and the
    # registry summary still lists the key at 0 rows.
    if 'Derivation' in df.columns:
        has_key = df['Derivation'].astype('string').fillna('').str.split('+').map(
            lambda ks: key in ks)
        keyed = df[has_key.to_numpy()]
    else:
        assert country in ('Togo', 'Senegal') and n == 0, country
        keyed = df.iloc[:0]
    assert len(keyed) == n, len(keyed)
    assert len(inputs) == n, len(inputs)
    assert rows(keyed) == rows(inputs)
    assert df.attrs['derivations'][country][key]['rows'] == n
