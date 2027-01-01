"""Senegal 16B acquisition labels on invented rows, including a reviewed line."""
from hashlib import sha256
from importlib import import_module
import runpy
import sys

import pandas as pd

import lsms_library as ll
from lsms_library import local_tools, s16b_corrections
from lsms_library.paths import countries_root


WAVE = '2021-22'
UNIT_COLUMNS = ['Unit_received_as_gift', 'Unit_purchased']


def _source():
    # Different orders on purpose. Use code 1 is kg, acquisition code 1 is g.
    return pd.DataFrame({
        'grappe': [9000] * 7, 'menage': [1] * 7, 'vague': [1] * 7,
        's16bq01': [1, 2, 3, 4, 5, 11, 12], 's16bq02': [1] * 6 + [2],
        's16bq03a': [98., 0., 3., 4., 5., None, None],
        's16bq03b': [1, 2, 5, 6, 3, None, None],
        's16bq03b_autre': [''] * 7, 's16bq04': [1] * 7, 's16bq04_autre': [''] * 7,
        's16bq05': [1] * 5 + [2, None], 's16bq06': [1] * 7, 's16bq06_autre': [''] * 7,
        's16bq07a': [1., 2., 3., 4., 5., None, None],
        's16bq07b': [1, 2, 3, 4, 5, None, None],
        's16bq08': [1] * 5 + [2, None], 's16bq09a': [5., 4., 3., 2., 1., None, None],
        's16bq09b': [5, 4, 3, 2, 1, None, 99],
        's16bq09c': [5., 4., 3., 2., 1., None, None],
    })


def _build(monkeypatch, raw):
    """Run the wave driver with a synthetic #2214 decision and the real #2343 rule."""
    decision = {('purchase-unit-read-as-kilogram', 'Urea', '(not crop-specific)',
                 2, 'Kilogramme'): (3,)}
    monkeypatch.setitem(s16b_corrections.REVIEWED, ('Senegal', WAVE),
                        (s16b_corrections._fingerprint(raw, decision), decision))
    sources = {
        '../Data/s16b_me_sen2021.dta': raw,
        '../Data/s16a_me_sen2021.dta': pd.DataFrame(
            {'grappe': [9000], 'menage': [1], 's16aq02': [1], 's16aq03': [1], 's16aq09a': [1.],
             's16aq09b': [1], 's16aq47': [float('nan')], 's16aq24a': [98.]}),
        # Section 16C, which the #2485 sack ruling reads for seed.
        '../Data/s16c_me_sen2021.dta': pd.DataFrame(
            {'grappe': [9000], 'menage': [1], 's16cq02': [1], 's16cq03': [1], 's16cq04': [1],
             's16cq07': [1], 's16cq08': [float('nan')], 's16cq10a': [4.], 's16cq10b': [2]}),
    }
    output = []

    def read(filename, *, convert_categoricals):
        assert not convert_categoricals
        return sources[filename].copy()

    def write(frame, filename):
        assert filename == 'plot_inputs.parquet'
        output.append(frame)

    script = countries_root() / 'Senegal' / WAVE / '_' / 'plot_inputs.py'
    with monkeypatch.context() as mp:
        mp.chdir(script.parent)
        mp.setattr(sys, 'path', sys.path.copy())
        mp.setattr(local_tools, 'get_dataframe', read)
        mp.setattr(local_tools, 'to_parquet', write)
        for name in ('senegal', 's16b_2021'):
            mp.delitem(sys.modules, name, raising=False)
        try:
            # No positive Sac Gros use or sack-priced purchase in this
            # invented file. Keep the release membership check live.
            mp.syspath_prepend(str(script.parents[2] / '_'))
            # Nor a sack of the later ruling: round 1 saw the five-unit
            # card, where the NPK line's code 3 is a tonne.
            for digest in ('_DECISION_DIGEST', '_SACK_DECISION_DIGEST'):
                mp.setattr(import_module('s16b_2021'), digest,
                           sha256(bytes(len(raw))).hexdigest())
            runpy.run_path(str(script), run_name='__main__')
        finally:
            for name in ('senegal', 's16b_2021'):
                sys.modules.pop(name, None)
    frame, = output
    return frame


def test_wave_maps_each_acquisition_card_after_review_and_keeps_filed_fields(monkeypatch):
    raw = _source()
    frame = _build(monkeypatch, raw)
    flat = frame.reset_index()
    pd.testing.assert_frame_equal(flat[raw.columns], raw.iloc[:-1], check_exact=True)
    assert flat['u'].tolist() == [
        'Kg', 'Sac Gros', 'Charrette asine', 'Charrette bovine', 'Sac moyen', 'Unknown']
    assert flat['Unit_received_as_gift'].iloc[:5].tolist() == [
        'Gramme', 'Kg', 'Tonne', 'Litre', 'Charrettée']
    assert flat['Unit_purchased'].iloc[:5].tolist() == [
        'Charrettée', 'Litre', 'Kg', 'Kg', 'Gramme']
    assert flat[UNIT_COLUMNS].iloc[-1].isna().all()
    assert all(isinstance(frame[c].dtype, pd.StringDtype) for c in UNIT_COLUMNS)
    assert pd.isna(flat['Quantity'].iloc[0]) and flat['Quantity'].iloc[1] == 0
    assert flat['Derivation'].notna().tolist() == [True, False, True, False, False, False]
    for alias, source in [('Quantity_received_as_gift', 's16bq07a'),
                          ('Quantity_purchased', 's16bq09a'), ('Value_purchased', 's16bq09c')]:
        pd.testing.assert_series_equal(flat[alias], flat[source], check_names=False)


def test_missing_acquisition_units_are_never_filled_from_use(monkeypatch):
    raw = _source()
    raw['s16bq07b'] = float('nan')
    frame = _build(monkeypatch, raw)
    assert frame['Unit_received_as_gift'].isna().all()
    assert frame['Unit_purchased'].eq('Kg').sum() == 2


def test_country_and_feature_keep_label_roles_and_nullable_diagnostics(monkeypatch, tmp_path):
    later = _build(monkeypatch, _source())
    earlier = pd.DataFrame({
        't': ['2018-19'], 'i': ['9000001'], 'input': ['Urea'],
        'crop': ['(not crop-specific)'], 'u': ['Kg'], 'Quantity': [1.],
        'Purchased': [True], 'Quantity_purchased': [1.], 'Unit_purchased': ['Kg'],
        'Unit_received_as_gift': ['Charrette'],
    }).set_index(later.index.names)
    path = tmp_path / 'two_waves.parquet'
    local_tools.to_parquet(pd.concat([earlier, later]), path, absolute_path=True)
    data = local_tools.get_dataframe(path)
    sample = data.index.to_frame(index=False)[['i', 't']].drop_duplicates()
    sample = sample.assign(v='9000', weight=1., panel_weight=1.,
                           strata='Test', Rural='Rural').set_index(['i', 't'])

    def cached(self, method_name, cache_path, waves, **options):
        assert self.name == 'Senegal'
        return {'sample': sample, 'plot_inputs': data}[method_name].copy(), waves, None

    monkeypatch.setattr(ll.Country, '_read_l2_country_cache', cached)
    country = ll.Country('Senegal').plot_inputs()
    feature = ll.Feature('plot_inputs')(['Senegal']).xs('Senegal', level='country')
    assert feature.index.get_level_values('plot_id').unique().tolist() == ['Farm-level']
    assert country.index.is_unique and feature.index.is_unique
    assert len(feature) == len(country) == len(data)
    checks = [c for c in later if c.endswith('_unlisted')]
    assert len(checks) == 7
    for frame in (country, feature):
        assert frame.index.get_level_values('v').notna().all()
        assert frame.xs('2018-19', level='t')[checks].isna().all(axis=None)
        rows = frame.xs(WAVE, level='t').sort_values('input_code_native')
        assert all(str(rows[c].dtype) == 'boolean' for c in checks)
        assert rows[checks].eq(False).sum().eq(len(rows)).all()
        assert rows['Unit_purchased'].eq('Kg').sum() == 2
        pd.testing.assert_frame_equal(rows[UNIT_COLUMNS].reset_index(drop=True),
                                      later[UNIT_COLUMNS].reset_index(drop=True))
