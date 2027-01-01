"""GH #1123: keep every native EHCVM input slot (Niger, Senegal, CotedIvoire).

`crop` is an index level of plot_inputs (t, i, input, crop, u) and every seed
label maps to the one input 'Seed', so a non-injective harmonize_seed_crop puts
two native seed slots on one key and core keeps one observed row.  Until
GH #1123 the catch-all slots -- 15 "Semences d'autres céréales", 'Plants/
boutures de tubercules' and 'Autres semences' -- all mapped to 'Autre crop' in
these three countries (Burkina_Faso's equivalent was PR #1189).  Measured on
the held sources: Niger 2018-19 lost 6 lines, Niger 2021-22 3, Senegal 15,
CotedIvoire 9 -- of which 5 (Senegal) and 8 (CotedIvoire) carried EQUAL
payloads, so the loss was silent even to the grain audit.

The fix splits the two named catch-alls (Benin/Togo/Burkina labels) and guards
each wave's declared index before the parquet is written.  NOT covered here:
Niger's ECVMA waves (2011-12, 2014-15), whose collisions are a repeated seed
SLOT naming the same crop -- a different defect, left open (see the ledger).

As in the Burkina/Benin tests, nothing here asserts post-collapse API
uniqueness: core makes that true by construction.  The tests count rows and
compare payloads against the native source lines.
"""
from pathlib import Path
import collections
import runpy
import sys

import numpy as np
import pandas as pd
import pytest

from lsms_library import Country, local_tools
from lsms_library.local_tools import df_from_orgfile
from lsms_library.paths import countries_root


CEREAL, TUBER, OTHER = 'Autre céréale', 'Autre tubercule', 'Autre crop'
SEED_LABELS = {
    15: "Semences d'autres céréales",
    19: 'Plants/boutures de tubercules',
    20: 'Autres semences',
}
# (country, wave) -> the catch-all s16bq01 codes present in the held source,
# their value labels (2018-19 Niger/CotedIvoire label 19 'Autres semences';
# Niger 2018-19 code 20 has NO value label) and the crop each must serve.
CASES = {
    ('Niger', '2018-19'): {
        'source': 's16b_me_ner2018.dta',
        'labels': {15: SEED_LABELS[15], 19: 'Autres semences', 20: 20},
        'crops': {15: CEREAL, 19: OTHER, 20: OTHER},
        'colliding': [15, 19]},
    ('Niger', '2021-22'): {
        'source': 's16b_me_ner2021.dta',
        'labels': dict(SEED_LABELS),
        'crops': {15: CEREAL, 19: TUBER, 20: OTHER},
        'colliding': [15, 19, 20]},
    ('Senegal', '2018-19'): {
        'source': 's16b_me_sen2018.dta',
        'labels': dict(SEED_LABELS),
        'crops': {15: CEREAL, 19: TUBER, 20: OTHER},
        'colliding': [15, 19, 20]},
    ('CotedIvoire', '2018-19'): {
        'source': 'Menage/s16b_me_CIV2018.dta',
        'labels': {15: SEED_LABELS[15], 19: 'Autres semences'},
        'crops': {15: CEREAL, 19: OTHER},
        'colliding': [15, 19]},
}
IDS = [f'{c}-{w}' for c, w in CASES]

# Applied native lines, before -> after (development 9a0ed5f3c -> this fix).
# Niger 2021-22 also has 4 lines whose whole payload is NA; _finalize_result's
# dropna(how='all') removes them, as it did before (not a collapse).
SERVED = {('Niger', '2018-19'): 13401, ('Niger', '2021-22'): 12435,
          ('Senegal', '2018-19'): 9916, ('CotedIvoire', '2018-19'): 11259}
HOLLOW = {('Niger', '2021-22'): 4}


def _seed_map(country):
    table = df_from_orgfile(countries_root() / country / '_' / 'categorical_mapping.org',
                            name='harmonize_seed_crop')
    return table.set_index('Original Label')['Preferred Label'].to_dict()


@pytest.mark.parametrize('country,wave', list(CASES), ids=IDS)
def test_present_catchall_slots_map_to_their_expected_crops(country, wave):
    seed = _seed_map(country)
    case = CASES[(country, wave)]
    got = {code: seed[str(label)] for code, label in case['labels'].items()}
    assert got == case['crops']
    colliding = [got[c] for c in case['colliding']]
    assert len(set(colliding)) == len(colliding), (
        f'{country} {wave}: the seed slots that used to collide share a crop: '
        f'{dict(zip(case["colliding"], colliding))}')


def _run_script(monkeypatch, country, wave, codes, *, seed_override=None):
    """Run the ACTUAL wave script on source-shaped lines, spying on the write."""
    case = CASES[(country, wave)]
    n = len(codes)
    numeric = pd.DataFrame({
        'vague': [1] * n, 'grappe': [7] * n, 'menage': [3] * n,
        's16bq01': codes, 's16bq02': [1] * n,
        's16bq03a': [1.25] * n, 's16bq03b': [2] * n,
        's16bq05': [2] * n, 's16bq07a': [np.nan] * n, 's16bq07b': [np.nan] * n,
        's16bq08': [2] * n, 's16bq09a': [np.nan] * n, 's16bq09b': [np.nan] * n,
        # Niger's EHCVM scripts read the amount paid too (GH #2214, ruling U11).
        's16bq09c': [np.nan] * n,
    })
    labelled = numeric.copy()
    labelled['s16bq01'] = labelled['s16bq01'].map(case['labels'])
    labelled['s16bq03b'] = 'Kilogramme'
    labelled['s16bq05'] = 'Non'
    labelled['s16bq08'] = 'Non'
    real_read = local_tools.get_categorical_mapping
    written = []

    def mapping(*args, tablename=None, **kwargs):
        out = real_read(*args, tablename=tablename, **kwargs)
        if tablename == 'harmonize_seed_crop' and seed_override:
            out = {**out, **seed_override}
        return out

    def source(filename, convert_categoricals=True, **kwargs):
        if country == 'Niger' and Path(filename).name in {
            's16a_me_ner2018.dta', 's16a_me_ner2021.dta',
        }:
            # This older guard exercises s16b only. An empty parcel supply
            # puts no additional rows through the new independent branch.
            assert convert_categoricals is False
            from niger import _PARCEL_AMOUNTS, _PARCEL_USES
            cols = ['grappe', 'menage', 's16aq02', 's16aq03', *_PARCEL_USES]
            cols.extend(c for amount, (unit, _) in _PARCEL_AMOUNTS.items()
                        for c in (amount, unit))
            return pd.DataFrame(columns=cols)
        assert Path(filename).name == Path(case['source']).name
        return (labelled if convert_categoricals else numeric).copy()

    root = countries_root() / country
    from tests.s16b_oracle import invented_s16b
    invented_s16b(monkeypatch, country, wave)
    monkeypatch.setattr(local_tools, 'get_dataframe', source)
    monkeypatch.setattr(local_tools, 'get_categorical_mapping', mapping)
    monkeypatch.setattr(local_tools, 'to_parquet',
                        lambda frame, *a, **k: written.append(frame.copy()))
    monkeypatch.chdir(root / wave / '_')
    monkeypatch.syspath_prepend(str(root / '_'))
    monkeypatch.delitem(sys.modules, country.lower(), raising=False)
    # The wave script imports its country's helpers by bare name.  Senegal
    # and Burkina Faso each have a `_/s16b_2021.py`, and runpy shares this
    # interpreter: a helper left in sys.modules is the wrong module for the
    # next country's script (GH #2485).
    helpers = {path.stem for path in (root / '_').glob('*.py')}
    for name in helpers:
        monkeypatch.delitem(sys.modules, name, raising=False)
    if country == 'CotedIvoire':
        # GH #2214: the country module pins seventeen lines of the released files, and a pin
        # its file does not hold raises; these source-shaped lines hold none of them.
        import importlib
        module = importlib.import_module('cotedivoire')
        monkeypatch.setattr(module, 'HERBICIDE_PURCHASES', {})
        monkeypatch.setattr(module, 'SACK_PRICE_PAYMENTS', {})
    try:
        runpy.run_path(str(root / wave / '_' / 'plot_inputs.py'),
                       run_name='__gh1123_regression__')
    except AssertionError:
        assert not written, 'uniqueness must be checked before the parquet write'
        raise
    finally:
        for name in helpers:
            sys.modules.pop(name, None)
    assert len(written) == 1
    return written[0]


@pytest.mark.parametrize('country,wave', list(CASES), ids=IDS)
def test_equal_payloads_on_distinct_catchall_slots_all_survive(monkeypatch, country, wave):
    case = CASES[(country, wave)]
    codes = case['colliding']
    out = _run_script(monkeypatch, country, wave, codes)
    assert len(out) == len(codes)
    assert out.index.is_unique
    assert sorted(out.index.get_level_values('crop')) == sorted(case['crops'][c] for c in codes)
    assert set(out.index.get_level_values('input')) == {'Seed'}
    assert out['Quantity'].tolist() == [1.25] * len(codes)


@pytest.mark.parametrize('country,wave', list(CASES), ids=IDS)
def test_the_pre_fix_catchall_fails_before_writing(monkeypatch, country, wave):
    case = CASES[(country, wave)]
    lossy = {str(case['labels'][c]): OTHER for c in case['colliding']}
    with pytest.raises(AssertionError, match=f'{country} plot_inputs {wave}:'):
        _run_script(monkeypatch, country, wave, case['colliding'], seed_override=lossy)


@pytest.mark.parametrize('country,wave', list(CASES), ids=IDS)
def test_a_repeated_native_key_fails_before_writing_and_names_no_household(
        monkeypatch, country, wave):
    with pytest.raises(AssertionError, match=r'1 duplicate tuple\(s\)') as error:
        _run_script(monkeypatch, country, wave, [15, 15])
    # The production message is aggregate-only: no household id, no source key.
    assert _HHID[country](7, 3) not in str(error.value)


# ---------------------------------------------------------------------------
# Real held source vs the API (cache-gated)
# ---------------------------------------------------------------------------

_INPUTS = {1: 'Organic manure', 2: 'Organic compost', 3: 'Urea', 4: 'Phosphate',
           5: 'NPK', 6: 'DAP', 7: 'Pesticide', 8: 'Herbicide', 9: 'Fungicide',
           10: 'Other phytosanitary'}
_NAMED = {11: 'Mil', 12: 'Sorgho', 13: 'Maïs en grain', 14: 'Riz Paddy',
          16: 'Coton', 17: 'Sésame', 18: 'Niébé/Haricots secs'}
# GH #1119 (2026-11-13): Senegal's maize and cowpea seed rows take the labels
# its crop_production serves (the Burkina Faso #1203 pattern).
_SENEGAL_CROP_LABELS = {13: 'Maïs', 18: 'Niébé'}
_HHID = {
    'Niger': lambda g, m: 'E_' + local_tools.format_id(g) + '0' + local_tools.format_id(m, zeropadding=2),
    'Senegal': lambda g, m: local_tools.format_id(g) + '0' + local_tools.format_id(m, zeropadding=2),
    'CotedIvoire': lambda g, m: local_tools.format_id(g) + local_tools.format_id(m, zeropadding=3),
}


def _expected_input_crop(country, wave, code):
    code = int(code)
    if code in _INPUTS:
        return _INPUTS[code], '(not crop-specific)'
    if country == 'Senegal' and code in _SENEGAL_CROP_LABELS:
        return 'Seed', _SENEGAL_CROP_LABELS[code]
    if code in _NAMED:
        return 'Seed', _NAMED[code]
    if country == 'Senegal' and code == 21:
        return 'Seed', 'Arachide'
    return 'Seed', CASES[(country, wave)]['crops'][code]


@pytest.fixture(scope='module')
def built():
    cache = {}

    def get(country):
        if country not in cache:
            cache[country] = Country(country).plot_inputs()
        return cache[country]
    return get


@pytest.mark.requires_s3
@pytest.mark.parametrize('country,wave', list(CASES), ids=IDS)
def test_every_real_native_line_and_payload_is_served(built, country, wave):
    """Every applied (household, s16bq01) line of the held source is served,
    on the expected (input, crop), with its exact Quantity / Purchased /
    Quantity_purchased / Received_as_gift / Quantity_received_as_gift.  The
    bindings are s16bq03a, the PURCHASE s16bq08 / s16bq09a and the GIFT
    s16bq05 / s16bq07a: re-pinned 2026-11-13 under the ruling "Extend to all
    four now (Recommended)" (Togo template 408d02a24); until then these four
    cells served the gift question as the purchase.  Multisets per (i, input,
    crop), so Niger 2018-19's two 'Autre crop' slots (19 and the unlabelled 20)
    are each counted."""
    case = CASES[(country, wave)]
    path = countries_root() / country / wave / 'Data' / case['source']
    raw = local_tools.get_dataframe(path, convert_categoricals=False)
    from tests.s16b_oracle import reviewed_answers
    raw = reviewed_answers(raw, country, wave)
    raw = raw.loc[raw['s16bq02'] == 1]
    native = ['grappe', 'menage', 's16bq01']
    assert not raw[native].isna().any(axis=None)
    assert not raw.duplicated(native).any()
    qty = pd.to_numeric(raw['s16bq03a'], errors='coerce')
    if (country, wave) == ('Niger', '2021-22'):
        qty = qty.mask(qty == 9999)          # GH #865 sentinel, as the script does
        # GH #2343 (ruling 2026-12-23): an organic total of 98 beside a plot of the same
        # household coded 98 at 16A.24 is unknown; stated here from the two raw files.
        s16a = local_tools.get_dataframe(path.with_name('s16a_me_ner2021.dta'),
                                         convert_categoricals=False)
        coded = set(zip(s16a.loc[s16a['s16aq24a'] == 98, 'grappe'],
                        s16a.loc[s16a['s16aq24a'] == 98, 'menage']))
        unknown = (raw['s16bq01'].isin([1, 2]) & qty.eq(98)
                   & pd.Series([k in coded for k in zip(raw['grappe'], raw['menage'])],
                               index=raw.index))
        assert int(unknown.sum()) == 23
    else:
        unknown = pd.Series(False, index=raw.index)
    purchased = raw['s16bq08'].map({1: True, 2: False})
    qpur = pd.to_numeric(raw['s16bq09a'], errors='coerce')
    if (country, wave) == ('CotedIvoire', '2018-19'):
        # GH #2214 (maintainer, 2026-12-24): 761/3's herbicide purchase is served at a
        # thousandth, a registered derivation pinned in the country module.
        from lsms_library.derivations import resolve_callable
        names = resolve_callable('lsms_library.countries.CotedIvoire._.cotedivoire:'
                                 'derive_herbicide_purchase_thousandfold').__globals__
        mask = names['_pinned_lines'](raw, names['HERBICIDE_PURCHASES'][wave], wave, 'test')
        assert int(mask.sum()) == 1
        qpur = qpur.mask(mask, qpur / 1000)
    gift = raw['s16bq05'].map({1: True, 2: False})
    qgift = pd.to_numeric(raw['s16bq07a'], errors='coerce')
    keep = ~(qty.isna() & purchased.isna() & qpur.isna() & gift.isna() & qgift.isna()
             & raw['s16bq09b'].isna() & raw['s16bq07b'].isna())
    assert int((~keep).sum()) == HOLLOW.get((country, wave), 0)
    qty = qty.mask(unknown)    # after the hollow test: a blanked line is still served
    ic = [_expected_input_crop(country, wave, c) for c in raw['s16bq01']]
    # The API serves ids after the panel crosswalk (GH #2425: 34 of Niger's 2021-22 households
    # are not served under their own grappe and menage), so the expected ids go through it too.
    served = (Country(country).updated_ids or {}).get(wave, {})
    ids = [_HHID[country](g, m) for g, m in zip(raw['grappe'], raw['menage'])]
    ids = [served.get(i, i) for i in ids]
    if (country, wave) == ('Niger', '2021-22'):
        assert 'E2_109003' in ids and 'E_109003' not in ids
    expected = collections.Counter(
        (i, inp, crop, _f(q), _b(p), _f(qp), _b(gf), _f(qg))
        for i, (inp, crop), q, p, qp, gf, qg, k in zip(
            ids, ic, qty, purchased, qpur, gift, qgift, keep) if k)

    api = built(country)
    if country == 'Niger':
        api = api.xs('Farm-level', level='plot_id')
    api = api.loc[api.index.get_level_values('t') == wave].reset_index()
    assert len(api) == SERVED[(country, wave)] == sum(expected.values())
    got = collections.Counter(
        (i, inp, crop, _f(q), _b(p), _f(qp), _b(gf), _f(qg))
        for i, inp, crop, q, p, qp, gf, qg in zip(
            api['i'], api['input'], api['crop'], api['Quantity'], api['Purchased'],
            api['Quantity_purchased'], api['Received_as_gift'], api['Quantity_received_as_gift']))
    assert got == expected


def _f(x):
    return None if pd.isna(x) else float(x)


def _b(x):
    return None if pd.isna(x) else bool(x)


# ---------------------------------------------------------------------------
# Niger: a failing wave guard must not vanish under LSMS_BUILD_BACKEND=make
# ---------------------------------------------------------------------------
#
# Review of GH #1123: the Niger country recipe ran the four wave scripts as
# ONE shell line joined by `;`, so a wave whose guard failed was ignored, and
# the country concatenator (also the framework's fallback after a failed make)
# skipped the missing wave parquet.  Measured: an injected 2018-19 collision
# returned the other three waves, 29,034 rows, with no Python warning.

NIGER_INPUT_WAVES = ['2011-12', '2014-15', '2018-19', '2021-22']


@pytest.mark.parametrize('failing', ['2011-12', '2018-19'])
def test_niger_make_recipe_stops_when_any_wave_script_fails(tmp_path, failing):
    """Real recipe with private producer/native command contract."""
    from tests._niger_make_fixture import NigerMake

    harness = NigerMake(tmp_path, 'plot_inputs', countries_root() / 'Niger/_/Makefile')
    harness.fail = failing
    proc = harness.run()
    assert proc.returncode != 0, 'a failed wave script must fail the country recipe'
    ran = (tmp_path / 'ran.log').read_text().split()
    assert ran[-1].endswith(f'/{failing}/_'), 'nothing may run after the failed wave'
    assert not any(r.endswith('/Niger/_') for r in ran), 'the concatenator must not run'
    assert not harness.target.exists(), 'a failed wave must not write the country target'


def _run_niger_concatenator(monkeypatch, tmp_path, waves_present):
    root = tmp_path / 'data'
    for t in waves_present:
        d = root / 'Niger' / t / '_'
        d.mkdir(parents=True)
        pd.DataFrame({'t': [t], 'i': ['x'], 'input': ['Urea'],
                      'crop': ['(not crop-specific)'], 'u': ['Kg'],
                      'Quantity': [1.0]}).set_index(['t', 'i', 'input', 'crop', 'u']
                                                    ).to_parquet(d / 'plot_inputs.parquet')
    written = []
    monkeypatch.setattr(local_tools, 'data_root',
                        lambda country=None: root / country if country else root)
    monkeypatch.setattr(local_tools, 'get_dataframe', lambda fn, **k: pd.read_parquet(fn))
    monkeypatch.setattr(local_tools, 'to_parquet',
                        lambda frame, *a, **k: written.append(frame.copy()))
    # The refusal now lives in niger.concat_wave_parquets (shared with the four
    # sibling concatenators); runpy.run_path does not put the script's own
    # directory on sys.path, so put it there, and import niger afresh.
    monkeypatch.syspath_prepend(str(countries_root() / 'Niger' / '_'))
    monkeypatch.delitem(sys.modules, 'niger', raising=False)
    monkeypatch.chdir(countries_root() / 'Niger' / '_')
    runpy.run_path(str(countries_root() / 'Niger' / '_' / 'plot_inputs.py'),
                   run_name='__gh1123_concat__')
    return written


def test_niger_concatenator_refuses_a_missing_wave(monkeypatch, tmp_path):
    present = [t for t in NIGER_INPUT_WAVES if t != '2018-19']
    with pytest.raises(FileNotFoundError, match='wave 2018-19 declares plot_inputs'):
        _run_niger_concatenator(monkeypatch, tmp_path, present)


def test_niger_concatenator_concatenates_every_wave(monkeypatch, tmp_path):
    written = _run_niger_concatenator(monkeypatch, tmp_path, NIGER_INPUT_WAVES)
    assert len(written) == 1
    assert sorted(written[0].index.get_level_values('t')) == NIGER_INPUT_WAVES



def test_running_a_wave_script_leaves_no_country_helper_importable_by_bare_name(monkeypatch):
    # GH #2485: Senegal 2018-19 imports `s16b_2021`; Burkina Faso has a module
    # of the same name, and got Senegal's when it ran later in the process.
    _run_script(monkeypatch, 'Senegal', '2018-19', [15])
    helpers = {path.stem for path in (countries_root() / 'Senegal' / '_').glob('*.py')}
    assert 's16b_2021' in helpers and not helpers & set(sys.modules)
