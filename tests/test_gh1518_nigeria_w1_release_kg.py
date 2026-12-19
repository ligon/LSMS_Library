"""W1 (2011Q1) harvest kilograms from the W1 release lookup (GH #1518, R32 (b)).

Ruling @ligon 2026-12-12, "We want (b)": the W2 rule
(``Nigeria::crop_production::w2-release-kg``) applied to W1's own
``w1agnsconversion.csv``, registered as ``Nigeria::crop_production::w1-release-kg``.

Two tiers.  The config tier builds invented A3 frames and reads no survey data.
The served tier (``requires_s3``) reads a WARM Nigeria ``crop_production``
parquet, never cold-builds, and re-reads the held release for the joins.

The W1 idiosyncrasy the rule rests on (``Nigeria/_/CONTENTS.org``, R32 entries):
the W1 lookup has NO kg / litre column, and it carries the jerry-can codes 91-95
at positive rates although their card labels state LITRES.  So the volume
exclusion is the eligible code set, not a property of the lookup, and the
volume test below is the one that must fail if that filter is dropped.
"""

import importlib.util
import re
import warnings

import numpy as np
import pandas as pd
import pytest

from lsms_library import Country, local_tools
from lsms_library.countries.Nigeria._ import nigeria as ng
from lsms_library.derivations import BASES, derivation_records
from lsms_library.paths import countries_root
from lsms_library.transformations import harvest_kg, harvest_kg_factors

COUNTRY = countries_root() / 'Nigeria'
SCRIPT = COUNTRY / '_' / 'crop_production.py'
A3 = COUNTRY / '2010-11/Data/Post Harvest Wave 1/Agriculture/secta3_harvestw1.dta'
LOOKUP = COUNTRY / '2010-11/Data/w1agnsconversion.csv'
KEY = 'Nigeria::crop_production::w1-release-kg'
LABELS = {1080: 'Maize', 1121: 'Yam--roots'}
INDEX = ['t', 'i', 'plot_id', 'crop', 'production_obs']

#: The W1 card as the held release decodes it (lowercase, no code prefix; the
#: bundle label cut at 60 characters; an unlabelled raw code arrives as digits).
CARD = {
    1: 'kilograms', 2: 'grams', 3: 'litres',
    13: 'sack/bag: big/large (100 kg)', 21: 'basket: small (15 kg)',
    33: 'basin: big/large (40 kg)',
    61: 'bundle of millet, g/corn, sugarcane, vegetable etc: small (1',
    91: 'jerry can, keg, rubber of palm oil: small(10 lt.)',
    5: '5',
}


@pytest.fixture
def a3():
    # (plot, cropid, native crop, native unit, Q6 amount, Q3)
    raw = pd.DataFrame([
        (1, 1, 1080, 13, 4, 1),       # 4 big sacks -> 400 kg
        (1, 2, 1121, 61, 3, 1),       # 3 small bundles (label truncated) -> 45 kg
        (1, 3, 1080, 21, 15, 1),      # Q6 == card weight: served as recorded, 225 kg
        (2, 1, 1080, 13, .5, 1),      # a fraction of a container -> 50 kg
        (1, 4, 1080, 91, 3, 1),       # jerry can (litres), matched in the lookup
        (1, 5, 1080, 3, 3, 1),        # litres: metric rung, matched in the lookup
        (1, 6, 1080, 1, 3, 1),        # kilograms: metric rung, matched
        (1, 7, 1080, 2, 300, 1),      # grams
        (1, 8, 1080, 5, 3, 1),        # unlabelled raw code
        (1, 9, 1080, 13, 3, 2),       # Q3 No
        (1, 10, 1080, 13, 3, pd.NA),  # Q3 missing
        (1, 11, 1080, 13, 0, 1), (1, 12, 1080, 13, pd.NA, 1),
        (1, 13, 1080, 13, -1, 1), (1, 14, 1080, 13, np.inf, 1),
        (1, 15, 1080, pd.NA, 3, 1),   # blank unit
        (1, 16, 1080, 33, 3, 1),      # a mass code the lookup lacks for this crop
        (1, 17, 7777, 13, 3, 1),      # no served crop label (not retained)
        (1, 18, 1080, 13, 3, 1),      # no household (not retained)
    ], columns=['plotid', 'cropid', 'sa3q2', 'sa3q6b', 'sa3q6a', 'sa3q3'])
    raw['sa3q6a'] = raw['sa3q6a'].astype('Float64')
    raw['sa3q6b'] = raw['sa3q6b'].astype('Int64')
    raw['sa3q3'] = raw['sa3q3'].astype('Int64')
    raw['hhid'] = 'fixture'
    raw.loc[raw.cropid.eq(18), 'hhid'] = pd.NA
    raw['sa3q11a'] = 1 + raw.index
    raw['sa3q11b'] = 1
    raw['sa3q12'] = 100 + 3 * raw.index
    raw['sa3q18'] = 500 + 7 * raw.index
    raw.index = 700 - 5 * raw.index
    raw = raw.sample(frac=1, random_state=11)
    dec = raw.copy()
    dec['sa3q6b'] = raw.sa3q6b.map(CARD).astype('category')
    dec['sa3q11b'] = raw.sa3q11b.map(CARD).astype('category')
    return raw, dec


@pytest.fixture
def lookup():
    data = [(1080, 13, 100), (1121, 61, 15), (1080, 21, 15), (1080, 91, 10),
            (1080, 3, 1), (1080, 1, 1), (7777, 13, 100)]
    return (pd.DataFrame(data, columns=['agcropid', 'nscode', 'conversion'])
            .assign(cropname='irrelevant to matching').sample(frac=1, random_state=3))


def _fr(raw, dec):
    return dict(df=raw, dec=dec, hhid='hhid', plot='plotid', crop='sa3q2', line='cropid',
                source_ref='dvc:synthetic:test', qty='sa3q6a', unit='sa3q6b',
                qty_sold='sa3q11a', unit_sold='sa3q11b', value_sold='sa3q12',
                sold_on='plot', value_harvested='sa3q18', perennial=False)


def _key(plot, line, crop='Maize'):
    return ('2011Q1', 'fixture', str(plot), crop, f'reported:crop_id:{line}')


ESTIMATES = {_key(1, 1): 400., _key(1, 2, 'Yam--roots'): 45., _key(1, 3): 225., _key(2, 1): 50.}


# --------------------------------------------------------------------------
# config tier: invented frames, no survey reads
# --------------------------------------------------------------------------

def test_only_eligible_lines_gain_an_estimate_and_nothing_else_moves(a3, lookup):
    raw, dec = a3
    with warnings.catch_warnings():
        warnings.simplefilter('ignore')
        base = ng.crop_production_for_wave('2011Q1', [_fr(raw, dec)], LABELS)
        out = ng.crop_production_w1(_fr(raw, dec), LABELS, lookup)
    assert base['Quantity_kg'].isna().all() and base['Derivation'].isna().all()
    pd.testing.assert_frame_equal(out.drop(columns=['Quantity_kg', 'Derivation']),
                                  base.drop(columns=['Quantity_kg', 'Derivation']))
    got = out['Quantity_kg'].dropna()
    want = pd.Series(ESTIMATES).rename_axis(INDEX).sort_index()
    pd.testing.assert_series_equal(got, want, check_names=False, check_index_type=False)
    assert out['Derivation'].dropna().eq(KEY).all()
    assert set(out.index[out['Derivation'].notna()]) == set(ESTIMATES)
    # Q6 == card weight (15 on a 15 kg basket) is served as recorded: 15 x 15.
    assert out.loc[_key(1, 3), 'Quantity_kg'] == 225.


def test_the_harvest_ladder_serves_them_on_survey_kg_and_moves_no_other_row(a3, lookup):
    raw, dec = a3
    with warnings.catch_warnings():
        warnings.simplefilter('ignore')
        base = ng.crop_production_for_wave('2011Q1', [_fr(raw, dec)], LABELS)
        out = ng.crop_production_w1(_fr(raw, dec), LABELS, lookup)
        for volume in (True, False):
            new = harvest_kg_factors(out, volume_as_mass=volume)
            old = harvest_kg_factors(base, volume_as_mass=volume)
            assert set(new.index[new.KgFactorSource.eq('survey_kg')]) == set(ESTIMATES)
            pd.testing.assert_frame_equal(new.drop(index=list(ESTIMATES)),
                                          old.drop(index=list(ESTIMATES)),
                                          check_index_type=False)


def test_volume_codes_are_never_converted(a3, lookup):
    """The jerry-can line has a card label and a positive lookup rate (W1's
    lookup has no kg / litre column), so ONLY the eligible code set keeps it
    out.  Dropping the volume filter must fail here."""
    raw, dec = a3
    assert lookup.set_index(['agcropid', 'nscode']).loc[(1080, 91), 'conversion'] == 10
    with warnings.catch_warnings():
        warnings.simplefilter('ignore')
        out = ng.crop_production_w1(_fr(raw, dec), LABELS, lookup)
    assert np.isnan(out.loc[_key(1, 4), 'Quantity_kg'])
    assert pd.isna(out.loc[_key(1, 4), 'Derivation'])
    units = ng._CROP_RELEASE['2010-11']['units']
    assert not units & set(range(91, 96))
    assert ng._W1_A3_VOLUME == frozenset(range(91, 96))


def test_the_eligible_codes_are_the_food_sides_w1_mass_card():
    """One card, two modules: the crop rule's codes are the W1-PH food card's
    mass codes (11-83), and its excluded codes are that card's litre codes."""
    spec = importlib.util.spec_from_file_location(
        '_nigeria_2010_11_mapping_r32', COUNTRY / '2010-11' / '_' / 'mapping.py')
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    assert ng._CROP_RELEASE['2010-11']['units'] == frozenset(mod.W1_PH_CARD_KG)
    assert ng._W1_A3_VOLUME == frozenset(mod.W1_PH_CARD_LITRES)


@pytest.mark.parametrize('change, message', [
    (lambda d: d.iloc[:0], 'nonempty'),
    (lambda d: d.assign(kg=1), 'columns'),
    (lambda d: d.rename(columns={'agcropid': 'cropcode'}), 'columns'),
    (lambda d: pd.concat([d, d.iloc[[0]]]), 'repeated native'),
    (lambda d: d.assign(agcropid=np.nan), 'native agcropid'),
    (lambda d: d.assign(nscode=13.5), 'native nscode'),
    (lambda d: d.assign(conversion=0), 'strictly positive'),
    (lambda d: d.assign(conversion=-1.), 'strictly positive'),
    (lambda d: d.assign(conversion=np.inf), 'strictly positive'),
])
def test_an_invalid_lookup_raises(a3, lookup, change, message):
    raw, dec = a3
    with pytest.raises(ValueError, match=rf'w1agnsconversion\.csv: .*{message}'):
        ng.crop_production_w1(_fr(raw, dec), LABELS, change(lookup))


def test_a_frame_naming_other_columns_than_the_rule_raises(a3, lookup):
    raw, dec = a3
    fr = _fr(raw.rename(columns={'sa3q6a': 'q6'}), dec.rename(columns={'sa3q6a': 'q6'}))
    fr['qty'] = 'q6'
    with pytest.raises(ValueError, match='the release rule reads'):
        ng.crop_production_w1(fr, LABELS, lookup)


def test_registry_inputs_are_exact_native_answers_and_reproduce(monkeypatch, a3, lookup):
    raw, dec = a3
    reads = []

    def reader(path, *, convert_categoricals):
        path = (SCRIPT.parent / path).resolve()
        reads.append((path, convert_categoricals))
        if path == A3:
            return (dec if convert_categoricals else raw).copy()
        if path == LOOKUP and not convert_categoricals:
            return lookup.copy()
        raise AssertionError(f'Unexpected reader: {path}')

    monkeypatch.setattr(local_tools, 'get_dataframe', reader)
    monkeypatch.setattr(ng, '_crop_labels', lambda **kwargs: LABELS)
    monkeypatch.setattr(Country, 'updated_ids',
                        property(lambda self: {'2011Q1': {'fixture': 'panel-fixture'}}))
    c = Country('Nigeria', preload_panel_ids=False)
    rec = c.derivations()[KEY]
    assert tuple(rec.columns) == ('Quantity_kg',)
    receipt = c.derivation_inputs(KEY)
    assert reads == [(A3, False), (A3, True), (LOOKUP, False)]
    assert receipt.index.names == INDEX and receipt.index.is_unique
    expected = pd.Series({tuple('panel-fixture' if j == 'fixture' else j for j in k): v
                          for k, v in ESTIMATES.items()}).rename_axis(INDEX).sort_index()
    got = pd.Series(rec.resolve()(receipt.sa3q6a, receipt.conversion), index=receipt.index)
    pd.testing.assert_series_equal(got, expected, check_exact=True, check_index_type=False)
    assert receipt.sa3q3.eq(1).all()
    assert receipt.sa3q6b.eq(receipt.nscode).all()
    assert receipt.sa3q2.eq(receipt.agcropid).all()
    assert set(receipt.columns) >= set(rec.raw_variables)
    with pytest.raises(ValueError, match='only to W1 post-harvest'):
        c.derivation_inputs(KEY, wave='2010Q3')


def test_the_registry_entry_discloses_what_the_ruling_requires():
    rec = derivation_records('Nigeria')[KEY]
    assert rec.waves == ['2010-11'] and tuple(rec.columns) == ('Quantity_kg',)
    assert rec.rows == {'t': '2011Q1'}
    assert all(a['basis'] in BASES for a in rec.assumptions)
    text = ' '.join(a['text'] for a in rec.assumptions)
    text = re.sub(r'\s+', ' ', text)
    for fact in ('1,775 of 1,775', '0.875', '59%', '0.78', '56%', '0.43', 'sack 0.19',
                 '15.5%', '97 lines (172,572 kg)', 'volume units are excluded',
                 '91-95'):
        assert fact in text, fact


def test_the_script_declares_the_w1_lookup_and_calls_the_w1_rule():
    """Read, never imported: the script runs data reads at module level."""
    source = SCRIPT.read_text()
    sections = re.split(r'^# -+ W\d (\S+) -+$', source, flags=re.M)
    w1 = dict(zip(sections[1::2], sections[2::2]))['2010-11']
    assert "get_dataframe('../2010-11/Data/w1agnsconversion.csv'" in w1
    assert 'crop_production_w1(dict(' in w1 and 'crop_labels, w1_conv))' in w1


def test_actual_managed_make_manifest_fingerprints_the_literal_sidecar():
    c = Country('Nigeria', preload_panel_ids=False)
    manifest, paths = c._make_declared_inputs('crop_production', _with_sources=True)
    assert LOOKUP in paths
    assert LOOKUP.with_suffix('.csv.dvc').is_file()
    assert manifest['sources'][str(LOOKUP)] == local_tools.source_fingerprint(LOOKUP)
    assert manifest['sources'][str(LOOKUP)].startswith('dvc:w1agnsconversion.csv:')


# --------------------------------------------------------------------------
# served tier: a WARM parquet (never cold-builds) and the held release
# --------------------------------------------------------------------------

@pytest.fixture(scope='module')
def served():
    """The API frame from a warm parquet that already carries the W1 key."""
    from lsms_library.local_tools import data_root, read_parquet_cache_waves
    path = data_root() / 'Nigeria' / 'var' / 'crop_production.parquet'
    try:
        cached = pd.read_parquet(path)
    except FileNotFoundError:
        pytest.skip('no warm Nigeria crop_production parquet')
    if 'Derivation' not in cached.columns or not cached['Derivation'].astype(str).eq(KEY).any():
        pytest.skip('warm Nigeria crop_production parquet predates R32 (re-warm needed)')
    coverage = read_parquet_cache_waves(path)
    if coverage is not None and '2010-11' not in set(coverage) and '2011Q1' not in set(coverage):
        pytest.skip('partial warm cache: lacks W1')
    import lsms_library as ll
    with warnings.catch_warnings():
        warnings.simplefilter('ignore')
        df = ll.Country('Nigeria', assume_cache_fresh=True).crop_production()
    assert df.index.is_unique
    return df


@pytest.mark.requires_s3
def test_served_w1_estimates_match_the_measured_count(served):
    keyed = served['Derivation'].astype('string').eq(KEY).fillna(False).to_numpy()
    t = served.index.get_level_values('t')
    assert set(t[keyed]) == {'2011Q1'}
    assert int(keyed.sum()) == 3148
    assert served.loc[keyed, 'Quantity_kg'].sum() == pytest.approx(5_283_511.45, abs=0.5)
    assert not served.loc[keyed, 'u'].isin(['Jerry Can', 'Kg', 'g', 'l']).any()
    rate = served.loc[keyed, 'Quantity_kg'] / served.loc[keyed, 'Quantity']
    assert set(np.round(rate.unique(), 6)) <= set(map(float, (
        20, 50, 100, 120, 15, 30, 50, 75, 10, 25, 40, 75, 5, 8, 15, 3, 5, 8, 15, 25, 40,
        60, 85, 110, 150, 1500, 2000, 2500)))
    summary = served.attrs.get('derivations', {}).get('Nigeria', {})
    assert summary.get(KEY, {}).get('rows') == 3148


@pytest.mark.requires_s3
def test_served_w1_rows_are_survey_kg_and_harvest_kg_doubles(served):
    with warnings.catch_warnings():
        warnings.simplefilter('ignore')
        w1 = served[served.index.get_level_values('t') == '2011Q1']
        f = harvest_kg_factors(w1)
        hk = harvest_kg(w1)
    keyed = w1['Derivation'].astype('string').eq(KEY).fillna(False).to_numpy()
    assert f.loc[keyed, 'KgFactorSource'].eq('survey_kg').all()
    assert f['KgFactorSource'].value_counts().to_dict() == {
        'metric': 6710, 'survey_kg': 3148, 'none': 3127}
    assert hk['Harvest_kg'].sum() == pytest.approx(10_318_671.0, abs=1.0)


@pytest.mark.requires_s3
def test_derivation_inputs_join_the_served_rows_and_reproduce_them(served):
    import lsms_library as ll
    with warnings.catch_warnings():
        warnings.simplefilter('ignore')
        c = ll.Country('Nigeria')
        inputs = c.derivation_inputs(KEY)
    rec = c.derivations()[KEY]
    assert list(inputs.index.names) == INDEX and inputs.index.is_unique
    keyed = served[served['Derivation'].astype('string').eq(KEY).fillna(False).to_numpy()]
    flat = keyed.reset_index()
    keyed_idx = pd.MultiIndex.from_frame(flat[INDEX].astype(str))
    in_idx = pd.MultiIndex.from_frame(inputs.reset_index()[INDEX].astype(str))
    assert set(in_idx) == set(keyed_idx)
    got = pd.Series(rec.resolve()(inputs.sa3q6a, inputs.conversion), index=in_idx)
    want = pd.Series(keyed['Quantity_kg'].to_numpy(), index=keyed_idx)
    pd.testing.assert_series_equal(got.sort_index(), want.sort_index(),
                                   check_names=False, check_exact=True)
    assert inputs['sa3q3'].eq(1).all()
    assert not inputs['sa3q6b'].isin(range(91, 96)).any()


@pytest.mark.requires_s3
def test_the_lookup_rate_is_the_card_weight_on_every_mass_row():
    """The registered assumption: 1,746 mass rows of the 1,775 that state a
    quantity (the other 29 are the litre codes)."""
    from lsms_library.local_tools import get_dataframe
    lk = get_dataframe(LOOKUP, convert_categoricals=False)
    raw = get_dataframe(A3, convert_categoricals=False)
    dec = get_dataframe(A3, convert_categoricals=True)
    labels = {}
    for code, lab in zip(pd.to_numeric(raw['sa3q6b'], errors='coerce'), dec['sa3q6b']):
        if pd.notna(code) and pd.notna(lab):
            labels[int(code)] = str(lab)

    def stated_kg(lab):
        m = re.search(r'\(([\d,.]+)\s*kg\)', lab)
        return float(m.group(1).replace(',', '')) if m else np.nan

    card = lk['nscode'].map(lambda c: stated_kg(labels.get(int(c), '')))
    stated = card.notna()
    assert int(stated.sum()) == 1746
    assert (card[stated] == lk.loc[stated, 'conversion']).all()
    assert set(lk['nscode']) == set(ng._W1_A3_SIZED)
