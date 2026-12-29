"""GH #1749: Mali 2017-18 serves ``s7fq13d`` ("Equivalent en Kg") as ``crop_production.KgFactor``.

Ruling (``isa-decisions.org``, 2026-11-13, "Mali 2017-18 s7fq13d, GH1749"): "Okay,
let's wire it."  Q7F13's fourth sub-column is the instrument's kilograms per ONE
harvest unit (the P2 enumerator manual, PDF p. 30, 7F.13: "on écrit le poids en Kg
d’une unité de l’UML reportée"), so it is the canonical ``KgFactor``, the ``reported``
rung of ``transformations.harvest_kg_factors``, as UNPS q6d is for Uganda.  It is
served as recorded (a 0 reads NA) and carries no ``Derivation`` key. The screen
refuses a factor above ``KG_FACTOR_MAX``. On ``Autre`` the row then stays unweighed
(GH #2457). The other refused rows still take ``survey_median``.

The source oracle reads ``eaci17_s7fp2.dta`` through ``get_dataframe`` and the crop
map through ``get_categorical_mapping``; the synthetic tests drive
``mali.crop_production_finalize`` on invented rows.
"""
import ast
import copy
import warnings
from collections import Counter
from pathlib import Path

import numpy as np
import pandas as pd
import pytest

import lsms_library as ll
from lsms_library import country as C, local_tools as L, transformations as T
from lsms_library.build_transforms import GrainConflictWarning
from lsms_library.derivations import MULTI_SEP
from lsms_library.countries.Mali._ import mali as M

COUNTRY_DIR = Path(M.__file__).resolve().parents[1]
KEY = ('Mali', 'crop_production')
WAVE = '2017-18'
FARM = 'Farm-level'

#: Measured cold at 1a2bd6bd9 (burst jobs 41288942, 41289107; base cd199d4a3 served
#: none 23,160 and metric 1,761).  A movement here is a data change to explain, not a
#: pin to bump. GH #1754 subsequently separated 7F and 11F medians: 104
#: trees lose the seasonal factor, and 71 kg trees use their metric factor.
# Issue 2457 (maintainer, 2026-12-24): the 534 refused `Autre` rows no longer take their
# unit's median, so they leave survey_median (was 2170) for none (was 1639).
PARTITION_2017_18 = {'reported': 21039, 'survey_median': 1636, 'none': 2173, 'metric': 73}
REFUSED_2017_18 = 2167
REFUSED_BY_UNIT = {'Charretée': 1581, 'Autre': 534, 'Grenier': 21, 'Sac': 31}


# --- the wiring, statically ------------------------------------------------------

def _kgfactor_entries(wave):
    tree = ast.parse((COUNTRY_DIR / wave / '_' / 'crop_production.py').read_text())
    return [v for n in ast.walk(tree) if isinstance(n, ast.Dict)
            for k, v in zip(n.keys, n.values) if isinstance(k, ast.Constant) and k.value == 'KgFactor']


def test_only_s7fq13d_is_wired_as_the_harvest_factor():
    entry, = _kgfactor_entries(WAVE)
    literals = {n.value for n in ast.walk(entry) if isinstance(n, ast.Constant)}
    assert 's7fq13d' in literals
    # The tree "Equivalent en Kg" fields stay unread (the sold ones are sometimes a total, GH #824).
    assert not {'s11fq11c', 's11fq14c'} & literals
    # 2014-15's sibling mixes factors and totals; it is not read at all.
    assert _kgfactor_entries('2014-15') == []


def test_kgfactor_is_declared_optional():
    import yaml

    class _SchemeLoader(yaml.SafeLoader):   # the scheme carries `!make` tags
        pass
    _SchemeLoader.add_multi_constructor('!', lambda loader, suffix, node: None)
    scheme = yaml.load((COUNTRY_DIR / '_' / 'data_scheme.yml').read_text(), Loader=_SchemeLoader)
    col = scheme['Data Scheme']['crop_production']['KgFactor']
    assert col == {'type': 'float', 'optional': True}


# --- the fold, on invented rows --------------------------------------------------

@pytest.fixture
def invented(monkeypatch):
    saved = copy.deepcopy(C._GRAIN_LEDGER.get(KEY))
    C._GRAIN_LEDGER.pop(KEY, None)
    monkeypatch.delenv('LSMS_GRAIN_STRICT', raising=False)
    monkeypatch.setattr(M, '_crop_labels', lambda x: x.astype('string'))
    monkeypatch.setattr(M, '_unit_labels', lambda x: x.astype('string'))

    def deny(*a, **kw):
        raise AssertionError('invented factor test attempted source acquisition')
    monkeypatch.setattr(L, '_ensure_dvc_pulled', deny)
    try:
        yield
    finally:
        C._GRAIN_LEDGER.pop(KEY, None)
        if saved is not None:
            C._GRAIN_LEDGER[KEY] = saved


def _rows(factors, *, plots=('1_1', '1_1')):
    return pd.DataFrame({
        't': WAVE, 'i': 'recorded-invented-household', 'plot_id': list(plots),
        'crop': 'Invented millet', 'u': 'Sac', 'Quantity': [3., 4.],
        'KgFactor': factors, 'Quantity_sold': np.nan, 'Value_sold': np.nan,
        'planting_month': pd.NA, 'harvest_month': pd.NA,
        'intercropped': pd.NA, 'perennial': False})


@pytest.mark.parametrize('factors,expected,conflict', [
    ([100., 100.], 100., False),
    ([100., 50.], np.nan, True),
    ([100., np.nan], np.nan, True),      # a missing factor disagrees: the Quantity is summed
    ([np.nan, np.nan], np.nan, False),
])
def test_a_repeated_key_keeps_only_an_agreed_factor(invented, factors, expected, conflict):
    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter('always')
        out = M.crop_production_finalize(_rows(factors))
    assert len(out) == 1 and out['Quantity'].iloc[0] == 7
    got = out['KgFactor'].iloc[0]
    assert (pd.isna(got) and pd.isna(expected)) or got == expected
    assert bool([w for w in caught if issubclass(w.category, GrainConflictWarning)]) == conflict
    reports = C.grain_reports(*KEY)
    assert bool(reports) == conflict
    if conflict:
        report, = reports
        assert report['columns'] == {'KgFactor': 1} and report['kind'] == 'cells_blanked'


def test_distinct_rows_keep_their_own_factor_and_a_wave_without_one_gets_nan(invented):
    out = M.crop_production_finalize(_rows([100., 50.], plots=('1_1', '1_2')))
    assert sorted(out['KgFactor'].tolist()) == [50., 100.]
    bare = M.crop_production_finalize(_rows([1., 1.], plots=('1_1', '1_2')).drop(columns='KgFactor'))
    assert 'KgFactor' in bare.columns and bare['KgFactor'].isna().all()
    assert pd.api.types.is_float_dtype(bare['KgFactor'])
    assert not C.grain_reports(*KEY)


# --- the served table ------------------------------------------------------------

@pytest.fixture(scope='module')
def built():
    with warnings.catch_warnings():
        warnings.simplefilter('ignore')
        return ll.Country('Mali').crop_production()


def _flat(built):
    flat = built.reset_index()
    flat['t'] = flat['t'].astype(str)
    return flat


@pytest.mark.requires_s3
def test_the_factor_is_on_2017_18_seasonal_rows_only(built):
    flat = _flat(built)
    kf = pd.to_numeric(flat['KgFactor'], errors='coerce')
    assert kf[flat['t'] != WAVE].isna().all()
    farm = flat['plot_id'].astype('string').eq(FARM).fillna(False)
    tree = flat['perennial'].astype('boolean').fillna(False)
    assert kf[farm | tree].isna().all()
    assert (kf.dropna() > 0).all()
    kg = (flat['t'] == WAVE) & flat['u'].astype('string').eq('Kg').fillna(False) & ~farm & ~tree
    assert kg.sum() > 1000 and (kf[kg] == 1).all()


@pytest.mark.requires_s3
def test_the_served_factors_are_the_files_answers(built):
    """The multiset of served factors equals the file's positive s7fq13d on rows the crop map keeps."""
    root = COUNTRY_DIR / WAVE
    s7f = L.get_dataframe(str(root / 'Data' / 'eaci17_s7fp2.dta'))
    crop_map = L.get_categorical_mapping(
        tablename='harmonize_food', idxvars='Code', dirs=[f'{root / "_"}/', f'{COUNTRY_DIR / "_"}/'],
        **{'Preferred Label': 'Preferred Label'})
    kept = s7f['s7fq03'].astype('string').str.strip().map(crop_map).notna()
    d = pd.to_numeric(s7f.loc[kept, 's7fq13d'], errors='coerce')
    flat = _flat(built)
    seasonal = flat[(flat['t'] == WAVE) & ~flat['plot_id'].astype('string').eq(FARM).fillna(False)
                    & ~flat['perennial'].astype('boolean').fillna(False)]
    served = pd.to_numeric(seasonal['KgFactor'], errors='coerce')
    assert len(seasonal) == int(kept.sum())
    assert Counter(served.dropna()) == Counter(d[d > 0])
    assert int(served.isna().sum()) == int((~(d > 0)).sum())


@pytest.mark.requires_s3
def test_no_derivation_key_is_minted_for_the_factor(built):
    flat = _flat(built)
    has = flat['KgFactor'].notna()
    # Keys on these rows name the sale's attachment or, since GH #1756, the harvest
    # window of an unfinished row; neither is a key for the factor.
    keys = {k for joined in flat.loc[has, 'Derivation'].dropna().astype(str)
            for k in joined.split(MULTI_SEP)}
    assert keys <= {M.DERIVATION_HH_CROP_SALE, M.DERIVATION_HARVEST_TO_DATE}, keys


@pytest.mark.requires_s3
def test_the_ladder_reads_it_through_the_unchanged_screen(built):
    with warnings.catch_warnings():
        warnings.simplefilter('ignore')
        fac = T.harvest_kg_factors(built)
    t = built.index.get_level_values('t').astype(str)
    src = fac['KgFactorSource'].astype(str)
    assert not (src[t != WAVE] == 'reported').any()
    assert dict(Counter(src[t == WAVE])) == PARTITION_2017_18
    rej = fac['kg_reported_rejected'].fillna(False).to_numpy(dtype=bool)
    kf = pd.to_numeric(built['KgFactor'], errors='coerce').to_numpy()
    assert int(rej.sum()) == REFUSED_2017_18
    # Every refusal is the 250 kg ceiling (a Kg row is 1, and the year signature is above it).
    assert (kf[rej] > T.KG_FACTOR_MAX).all()
    u = built['u'].astype(str).to_numpy()
    assert dict(Counter(u[rej])) == REFUSED_BY_UNIT
    # A refused row falls to its unit's survey_median, except for `Autre`,
    # which gives no common size across households (issue 2457).
    assert (src[rej] == np.where(u[rej] == 'Autre', 'none', 'survey_median')).all()


@pytest.mark.requires_s3
def test_7f_unknown_condition_uses_all_reports_for_the_unit(built):
    """GH #1968. Reconstruct both medians from the screened 7F reports."""
    with warnings.catch_warnings():
        warnings.simplefilter('ignore')
        f = T.harvest_kg_factors(built).reset_index(drop=True)
    flat = _flat(built)
    seasonal = flat.t.eq(WAVE) & flat.perennial.eq(False).fillna(False)
    units = flat.u.where(seasonal)
    for unit, n_cell, n_unit, old, new, rows, delta in [
        ('Autre', 67, 183, 3, 15, 392, 810_123.12),
        ('Charretée', 241, 2_148, 200, 250, 136, 271_900),
    ]:
        pool = units.eq(unit).fillna(False)
        cell = pool & flat.condition.eq('unknown_condition')
        fine = f.loc[cell, 'kg_reported'].dropna()
        coarse = f.loc[pool, 'kg_reported'].dropna()
        assert (len(fine), fine.median()) == (n_cell, old)
        assert (len(coarse), coarse.median()) == (n_unit, new)
        if unit == 'Autre':     # issue 2457: "other" takes no averaged weight
            assert f.loc[pool, 'kg_survey_median'].isna().all()
            refused = cell & f.kg_reported_rejected
            assert refused.sum() == rows
            assert f.loc[refused, 'KgFactorSource'].eq('none').all()
            assert f.loc[refused, 'kg_per_unit'].isna().all()
            # Keep the GH #1968 check on what changing the donor pool used
            # to add. Neither median now contributes to the served harvest.
            assert flat.loc[refused, 'Quantity'].sum() * (new - old) == pytest.approx(
                delta, rel=1e-9)
            continue
        assert f.loc[cell, 'kg_survey_median'].eq(new).all()
        served = cell & f.KgFactorSource.eq('survey_median')
        assert served.sum() == rows
        assert f.loc[served, 'kg_reported_rejected'].all()
        assert f.loc[served, 'kg_per_unit'].eq(new).all()
        assert flat.loc[served, 'Quantity'].sum() * (new - old) == pytest.approx(delta, rel=1e-9)

    # A recorded state still has its own 92 donors, even for the same unit.
    shelled = units.eq('Charretée').fillna(False) & flat.condition.eq('shelled')
    reports = f.loc[shelled, 'kg_reported'].dropna()
    assert (len(reports), reports.median()) == (92, 200)
    filled = f.loc[shelled & f.KgFactorSource.eq('survey_median'), 'kg_per_unit']
    assert len(filled) == 131 and filled.eq(200).all()


#: harvest_kg for 2017-18, measured cold (burst job 41289107; red team job 41290049): it was
#: 1,656,240.75 kg on 1,736 plot-crops at base cd199d4a3.  The other waves are unchanged by
#: the wiring (frame-equal, measured) and are deliberately not pinned here.
# GH #1754: the 104 tree rows that had no supported fallback contributed 373,151 kg.
# GH #1436 (ruling R39 a, 2026-12-11): serving s7fq13b on the condition level splits the
# survey_median rung's (u, condition) cells, so 659 survey_median rows change factor (Autre
# blank-state 15 -> 3 kg, 392 rows, 382 of them cotton; Charretee blank-state and shelled
# 250 -> 200 kg, 267 rows): 32,417,919.26 -> 31,280,246.14 kg.  No rung, reported or metric
# row, or other wave moved (cold base 1977a4a91 vs head, pool runs ml-build-{base,head}-1).
# GH #1968, cold against 41b106c9f. The two missing-state cells above regain
# 810,123.12 and 271,900 kg. The 131 shelled carts retain the 200 kg factor.
# Issue 2457: 534 `Autre` harvests have no weight, 1,042,722.90 kg (was 32,362,269.26 kg
# on 23,256 plot-crops).
HARVEST_KG_2017_18 = 31_319_546.36


@pytest.mark.requires_s3
def test_harvest_kg_2017_18(built):
    with warnings.catch_warnings():
        warnings.simplefilter('ignore')
        hk = T.harvest_kg(built)
    t = hk.index.get_level_values('t').astype(str)
    got = float(pd.to_numeric(hk['Harvest_kg'])[np.asarray(t == WAVE)].sum())
    assert got == pytest.approx(HARVEST_KG_2017_18, rel=1e-9)
    # GH #1754 removed 103 harvest keys. GH #2457 removes a further
    # 534 keys, one per refused Autre report in this wave.
    assert int((t == WAVE).sum()) == 22_722
