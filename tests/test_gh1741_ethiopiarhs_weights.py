"""GH #1741. ERHS equal weights are a library choice on the main sample only."""
import pandas as pd
import pytest

import lsms_library as ll
from lsms_library.local_tools import format_id, get_dataframe
from lsms_library.paths import countries_root

NAME = 'EthiopiaRHS'
KEY = 'EthiopiaRHS::sample::uniform-weights'
WEIGHTS = ['weight', 'panel_weight']
ASSIGNED = {'1989': 338, '1994a': 1480, '1994b': 1480, '1995': 1480,
            '1997': 1475, '1999': 1475, '2004': 1368, '2009': 1357}


def test_equal_weighting_is_a_choice_for_both_fields_only():
    country = ll.Country(NAME, preload_panel_ids=False)
    record = country.derivations('sample')[KEY]
    assert record.columns == WEIGHTS
    assert record.bases == ('modelling-choice',)
    assert 'do not expand to a population' in record.assumptions[0]['text']
    assert set(record.waves) == set(country.waves) == set(ASSIGNED)
    assert all(r.strata_holds == 'geographic-proxy' and 'derivation' not in r.served_strata
               for r in country.sampling.values())
    assert callable(record.resolve('inputs'))
    assert record.resolve()(pd.DataFrame(index=range(2))).equals(
        pd.DataFrame({'weight': [1., 1.], 'panel_weight': [1., 1.]}))


def _main_source(country, wave):
    """Independently reconstruct the main sample using the original fields."""
    spec = country[wave].resources['sample']
    file = spec['file'][0] if wave in ('1994b', '1995') else spec['file']
    geography = spec['myvars']['v']
    household = {'1997': 'q1d', '1999': 'hh'}.get(wave, 'hhid')
    columns = [geography, household] + (['cons6'] if wave == '2004' else [])
    raw = get_dataframe(countries_root() / NAME / wave / 'Data' / file,
                        columns=columns, convert_categoricals=False, missing_codes=False)
    raw = raw[columns].dropna()
    number = raw[household].map(format_id)
    if wave != '1989':
        number = raw[geography].map(format_id) + '_' + number
    rows = raw.assign(i=number, t=wave).drop_duplicates('i')
    return rows.set_index(['i', 't'])


@pytest.mark.requires_s3
def test_exact_raw_inputs_replay_only_the_assigned_weights():
    country = ll.Country(NAME)
    sample = country.sample()
    derive = country.derivations('sample')[KEY].resolve()
    by_wave = []
    for wave, count in ASSIGNED.items():
        raw = country.derivation_inputs(KEY, wave=wave)
        expected = _main_source(country, wave)
        assert raw.index.is_unique and len(raw) == count
        assert raw.sort_index().equals(expected.sort_index())
        by_wave.append(raw)
    all_inputs = country.derivation_inputs(KEY)
    assert all_inputs.sort_index().equals(pd.concat(by_wave).sort_index())
    assert len(sample) == 10468 and sample.index.is_unique
    assigned = sample.index.isin(all_inputs.index)
    assert assigned.sum() == len(all_inputs) == 10453
    assert sample.Derivation[assigned].eq(KEY).fillna(False).all()
    actual = sample.loc[all_inputs.index, WEIGHTS]
    assert actual.notna().all().all() and actual.eq(1.).all().all()
    assert actual.astype(float).equals(derive(all_inputs))
    extra = sample[~assigned]
    assert extra.groupby('t').size().to_dict() == {'1994b': 3, '1995': 12}
    assert extra[WEIGHTS + ['Derivation']].isna().all().all()


@pytest.mark.requires_s3
def test_feature_and_wave_selection_count_only_assigned_rows():
    country = ll.Country(NAME)
    sample = country.sample()
    feature = ll.Feature('sample')([NAME])
    subset = country.sample(waves=['1994b', '1995'])
    for frame, count in [(sample, 10453), (feature, 10453), (subset, 2960)]:
        assert frame.attrs['derivations'][NAME][KEY] == {
            'rows': count, 'columns': WEIGHTS, 'in': 'sample'}
        assert frame.Derivation.isna().sum() == 15
        assert frame.Derivation.notna().equals(frame.weight.notna())
        assert frame.Derivation.dropna().eq(KEY).all()
    assert feature.xs(NAME, level='country').sort_index().equals(sample.sort_index())
