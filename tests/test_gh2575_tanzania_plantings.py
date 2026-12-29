"""Seasonal planting rosters, including Tanzania's two NPS round 4 samples."""
import pandas as pd
import pytest

import lsms_library as ll
from lsms_library.countries.Tanzania._ import tanzania_nps_plots as plots
from lsms_library.countries.Tanzania._ import tanzania_plantings as plant
from lsms_library.local_tools import format_id, source_fingerprint
from lsms_library.paths import countries_root


def test_planting_labels_use_the_active_country_config(tmp_path, monkeypatch):
    config = tmp_path / 'Tanzania' / '_'
    config.mkdir(parents=True)
    (config / 'categorical_mapping.org').write_text("""\
#+name: harmonize_crop
| Code | Preferred Label |
|------+-----------------|
|   11 | Local crop      |
|   12 | Second crop     |

#+name: nps_intercropping
| Code | Label       |
|------+-------------|
|    1 | Mixed stand |
|    2 | Pure stand  |

#+name: nps_plot_fraction
| Code | Round 1   | Later rounds |
|------+-----------+--------------|
|    1 | One of 4  | One quarter  |
|    2 | Two of 4  | One half     |
""", encoding='utf-8')
    monkeypatch.setenv('LSMS_COUNTRIES_ROOT', str(tmp_path))
    crop, stand, first, later = plant._labels()
    assert (crop[11], stand[1], first[1], later[1]) == (
        'Local crop', 'Mixed stand', 'One of 4', 'One quarter')


def _synthetic():
    # Repeated code on either side of an empty roster slot. A different
    # code maps to the same preferred crop name. Only the repeats get suffixes.
    raw = pd.DataFrame({
        'h': ['a'] * 6, 'p': ['p'] * 6, 'c': [1, None, 2, 1, 3, 4],
        's4aq3': [1, None, 2, 2, 2, None],
        's4aq4': [1, None, 3, None, .25, None],
        's4aq6': [1, None, 2, 1, 1, None],
    }, index=range(9, 15))
    positioned = plant._source_positions(raw, 'h', 'p', 'c')
    keys = positioned.c.astype('Int64')
    return positioned.assign(i='a', plot_id='p', _code=keys, _corrected=False)


def _answers(rows, fingerprint='dvc:file:abc'):
    _, stand, first, later = plant._labels()
    labels = {1: 'Same', 2: 'Same', 3: 'Different'}, stand, first, later
    return plant._answers(rows, '4A', '2008-09', 'source', fingerprint, labels)


def test_native_repeat_positions_and_answer_exceptions():
    raw = _synthetic()
    omitted = plant.no_crop_code(raw, 'c', ('s4aq3', 's4aq4', 's4aq6'))
    out = _answers(raw.loc[~omitted]).reset_index()
    assert list(out.planting_obs) == [
        'reported:4A:1/row:dvc:file:abc:0', 'reported:4A:2',
        'reported:4A:1/row:dvc:file:abc:3', 'reported:4A:3', 'reported:4A:4']
    assert list(out.j) == ['Same', 'Same', 'Same', 'Different', 'crop_4']
    assert out.EntirePlot.iloc[:4].tolist() == [True, False, False, False]
    assert out.OffRoute.tolist() == [True, False, False, False, False]
    assert out.ShareIssue.dropna().to_dict() == {
        0: 'whole-and-fraction', 2: 'missing-fraction', 3: 'unlabelled-fraction'}
    assert out.ShareReported.dropna().to_dict() == {0: 1, 1: 3, 3: .25}
    assert out.ShareCode.dropna().to_dict() == {0: 1, 1: 3}
    assert out.ShareCategory.dropna().to_dict() == {0: 'QUARTER', 1: 'THREE-QUARTERS'}
    assert out.Stand.iloc[:4].tolist() == ['Yes', 'No', 'Yes', 'Yes']
    assert out.intercropped.iloc[:4].tolist() == [True, False, True, True]
    assert out.loc[4, ['EntirePlot', 'Stand', 'intercropped', 'ShareCode']].isna().all()
    assert out[['PlotAreaPlanted', 'AreaUnit']].isna().all().all()
    assert 'percent_planted' not in out


def test_reject_observation_collisions_even_with_distinct_names():
    raw = _synthetic().dropna(subset=['c'])
    with pytest.raises(ValueError, match='fingerprint'):
        _answers(raw, 'missing:file')
    part = _answers(raw.iloc[:1])
    with pytest.raises(ValueError, match='overlapping'):
        plant._combine([part, part.rename(index={'Same': 'Else'}, level='j')])


def test_refuse_new_codes_or_omissions_with_planting_evidence():
    raw = _synthetic()
    for key, value in [('s4aq3', 2), ('s4aq4', 1), ('s4aq6', 2), ('zaoname', 'crop')]:
        changed = raw.copy()
        changed.loc[1, key] = value
        with pytest.raises(ValueError, match='without a crop code'):
            plant.no_crop_code(changed, 'c', ('s4aq3', 's4aq4', 's4aq6'))
    for column in ('s4aq3', 's4aq4', 's4aq6'):
        changed = raw.dropna(subset=['c'])
        changed.loc[0, column] = 9
        with pytest.raises(ValueError, match='unrecognised'):
            _answers(changed)


@pytest.mark.parametrize('folder,files', [('2008-15', 25), ('2019-20', 2), ('2020-21', 2)])
def test_all_sources_named_in_the_wave_fingerprint(folder, files):
    from lsms_library._build_registry import framework_imports_fingerprint
    from lsms_library.local_tools import scan_script_data_refs

    script = countries_root() / 'Tanzania' / folder / '_' / 'plantings.py'
    assert framework_imports_fingerprint((str(script),))
    refs = set(scan_script_data_refs(script))
    refs.remove('plantings.parquet')  # The scanner also finds the output path.
    assert len(refs) == files
    for member in refs:
        path = (script.parents[1] / 'Data' / member).resolve()
        assert path.suffix.lower() == '.dta'
        assert source_fingerprint(path).startswith('dvc:')


# Counts by original release, before summing across samples or seasons.
# Each pair gives the number of rows in the file and the number with a crop.
ROSTERS = [
    (76, '2008-09', 1, 'hhid', (5704, 5703), (2028, 2026)),
    (1050, '2010-11', 2, 'y2_hhid', (8206, 6001), (6742, 1791)),
    (2252, '2012-13', 3, 'y3_hhid', (10183, 7934), (6450, 2225)),
    (2862, '2014-15', 4, 'y4_hhid', (7126, 5585), (4135, 1287)),
    (3455, '2014-15', 4, 'y4_hhid', (2014, 1562), (1177, 326)),
    (3885, '2019-20', None, 'sdd_hhid', (1379, 1379), (290, 290)),
    (5639, '2020-21', None, 'y5_hhid', (5606, 5606), (1129, 1129)),
]


def _original(country, catalog, wave, n, side, columns):
    """Read each member independently of the planting script's manifest."""
    root = countries_root() / 'Tanzania'
    if n is not None:
        from examples.tanzania_nps_agriculture import source

        sample = {2862: 'Refresh', 3455: 'Extended'}.get(catalog)
        f = source(n, '4' + side, sample=sample, columns=columns)
        folder = '2014-15-EXT' if catalog == 3455 else '2008-15'
        path = root / folder / f.attrs['nps']['file']
    else:
        name = f'AG_SEC_4{side.upper()}.dta' if catalog == 3885 else f'ag_sec_4{side}.dta'
        f = country[wave].sources.read('Data/' + name, columns=columns)
        path = root / wave / 'Data' / name
    return f.reset_index(drop=True), path


@pytest.fixture(scope='module')
def released():
    country = ll.Country('Tanzania')
    frame = country.plantings()
    assert set(frame.index.names) == {'t', 'i', 'v', 'plot_id', 'j', 'season', 'planting_obs'}
    assert frame.index.droplevel(['v', 'j']).is_unique and len(frame) == 42844
    return country, frame


@pytest.mark.requires_s3
@pytest.mark.parametrize('catalog,wave,n,hh,long,short', ROSTERS)
@pytest.mark.parametrize('side,season', [('a', 'long rains'), ('b', 'short rains')])
def test_every_original_answer_and_position(released, catalog, wave, n, hh, long, short, side, season):
    country, served = released
    plot = 'plot_id' if catalog == 5639 else 'plotnum'
    crop = 'zaocode' if n else 'cropid'
    whole, part, stand = ([f's4{side}q{k}' for k in (3, 4, 6)] if n == 1
                          else [f'ag4{side}_{k}' for k in ('01', '02', '04')])
    raw, path = _original(country, catalog, wave, n, side, [hh, plot, crop, whole, part, stand])
    repeat = raw.duplicated([hh, plot, crop], keep=False)
    rows = raw[raw[crop].notna()].copy()
    assert (len(raw), len(rows)) == (long if side == 'a' else short)
    ids = rows[hh].map(format_id) if n is None else rows[hh]
    if n == 3:
        ids = ids.map(plots.derive_corrected_y3_hhid)
    walk = country.updated_ids.get(wave, {})
    rows['i'] = ids.map(lambda h: walk.get(h, h))
    rows['plot_id'] = rows[plot].map(format_id)
    code = rows[crop].astype('Int64')
    token = 'reported:4' + side.upper() + ':' + code.astype('string')
    suffix = '/row:' + source_fingerprint(path) + ':' + rows.index.astype(str)
    rows['planting_obs'] = token.where(~repeat.loc[rows.index], token + suffix)
    keys = ['i', 'plot_id', 'planting_obs']
    actual = served.xs((wave, season), level=('t', 'season'))
    actual = actual[actual.SourceMember == f'{catalog}/{path.name}'].reset_index().set_index(keys)
    expected = pd.MultiIndex.from_frame(rows[keys])
    assert len(actual) == len(rows) and expected.is_unique and expected.isin(actual.index).all()
    actual = actual.reindex(expected).reset_index(drop=True)
    for name, original in [('CropCode', code), ('EntirePlotCode', rows[whole]),
                           ('ShareReported', rows[part]), ('StandCode', rows[stand])]:
        kind = 'Float64' if name == 'ShareReported' else 'Int64'
        assert actual[name].equals(original.astype(kind).reset_index(drop=True)), name
    assert actual.EntirePlot.equals(actual.EntirePlotCode.eq(1))
    assert actual.intercropped.equals(actual.StandCode.eq(1))
    assert actual.Stand.equals(actual.StandCode.map({1: 'Yes', 2: 'No'}).astype('string'))
    labels = {1: 'QUARTER', 2: 'HALF', 3: 'THREE-QUARTERS'} if n == 1 else {1: '1/4', 2: '1/2', 3: '3/4'}
    classified = actual.ShareReported.where(actual.ShareReported.isin(labels)).astype('Int64')
    assert actual.ShareCode.equals(classified)
    assert actual.ShareCategory.equals(classified.map(labels).astype('string'))


@pytest.mark.requires_s3
def test_no_area_inferred_and_no_unanswered_or_off_route_line_lost(released):
    _, frame = released
    assert str(frame.PlotAreaPlanted.dtype) == 'Float64'
    assert str(frame.AreaUnit.dtype) == 'string'
    assert frame[['PlotAreaPlanted', 'AreaUnit']].isna().all().all()
    assert 'percent_planted' not in frame
    assert frame.EntirePlot.value_counts().to_dict() == {True: 23433, False: 17951}
    assert frame.intercropped.value_counts().to_dict() == {True: 26529, False: 14855}
    assert frame[['EntirePlot', 'intercropped', 'ShareReported']].isna().all(axis=1).sum() == 1458
    assert frame.ShareCode.value_counts().to_dict() == {1: 8870, 2: 6730, 3: 2348}
    sdd = frame.xs('2019-20', level='t')
    assert sdd.ShareCategory.eq('3/4').groupby(level='season').sum().to_dict() == {
        'long rains': 92, 'short rains': 20}
    assert frame.ShareIssue.value_counts().to_dict() == {
        'whole-and-fraction': 5, 'missing-fraction': 6, 'unlabelled-fraction': 2}
    assert frame.OffRoute.equals(frame.EntirePlot.fillna(False) & frame.ShareReported.notna())
    assert str(frame.OffRoute.dtype) == 'boolean'
    # Arrow-backed strings can yield a bool[pyarrow] comparison mask.
    issue = frame.ShareIssue
    assert frame.OffRoute.equals(issue.eq('whole-and-fraction').fillna(False).astype('boolean'))
    no = frame.EntirePlot.eq(False).fillna(False)
    missing = issue.eq('missing-fraction').fillna(False).astype('boolean')
    literal = issue.eq('unlabelled-fraction').fillna(False).astype('boolean')
    assert missing.equals(no & frame.ShareReported.isna())
    assert literal.equals(no & frame.ShareReported.eq(.25).fillna(False))
    assert frame.loc[literal, ['ShareCode', 'ShareCategory']].isna().all().all()


@pytest.mark.requires_s3
def test_planting_crop_and_sample_keys_agree_including_every_repeat(released):
    country, frame = released
    data = frame.reset_index()
    plot_season = ['t', 'i', 'plot_id', 'season']
    assert len(data[plot_season].drop_duplicates()) == 26716
    assert data.v.isna().sum() == 201
    assert data.j.eq('crop_102').sum() == 1
    # Only production_obs uses the within-group counter. Reconstruct it
    # from the original file order of the planting rows before matching.
    parts = data.planting_obs.str.split('/row:', n=1, expand=True)
    data['production_obs'] = parts[0]
    data['pos'] = parts[1].str.rsplit(':', n=1).str[-1].astype('Int64')
    data = data.sort_values('pos')
    groups = data.groupby(plot_season + ['CropCode'])
    repeated = groups.cumcount()
    assert data.pos.notna().sum() == 25 and repeated.gt(0).sum() == 13
    assert (data.pos.notna() == groups.CropCode.transform('size').gt(1)).all()
    # The repeated crop positions cannot be distinguished by their
    # whole-plot, share or intercropping answers, including missing answers.
    duplicate_groups = data.loc[data.pos.notna()].groupby(plot_season + ['CropCode'])
    assert duplicate_groups.ngroups == 12
    questions = ['EntirePlotCode', 'ShareReported', 'StandCode']
    assert duplicate_groups[questions].nunique(dropna=False).eq(1).all(axis=None)
    data.loc[data.pos.notna(), 'production_obs'] += '/row:' + repeated[data.pos.notna()].astype('string')
    crops = country.crop_production().reset_index()
    crops = crops[crops.production_obs.str.startswith(('reported:4A:', 'reported:4B:'))]
    keys = plot_season + ['production_obs']
    columns = ['j', 'v', 'intercropped', 'season_year']
    match = data.set_index(keys)[columns].sort_index()
    other = crops.set_index(keys)[columns].sort_index()
    assert match.index.is_unique and other.index.is_unique
    pd.testing.assert_frame_equal(match, other, check_exact=True, check_dtype=False, check_index_type=False)


@pytest.mark.requires_s3
def test_omission_and_correction_inputs_and_conflicting_years(released):
    country, frame = released
    no_code = 'Tanzania::plantings::no-crop-code'
    conflict = 'Tanzania::plantings::season-year-conflict-withheld'
    summary = frame.attrs['derivations']['Tanzania']
    assert summary[no_code]['rows'] == summary[conflict]['rows'] == 0
    assert summary[plant.CORRECTION]['rows'] == 1
    omitted = country.derivation_inputs(no_code)
    assert len(omitted) == 19325
    assert omitted.groupby(omitted.SourceMember.str.split('/').str[0]).size().to_dict() == {
        '76': 3, '1050': 7156, '2252': 6474, '2862': 4389, '3455': 1303}
    assert not omitted.duplicated(['SourceMember', 'SourceRow']).any()
    assert omitted.zaocode.isna().all()
    # One apparently empty planting slot still has seed and harvest answers.
    extra = omitted[omitted.ag4a_10a_1.notna() & omitted.ag4a_19.notna()]
    assert len(extra) == 1 and extra.SourceMember.str.startswith('2862/').all()
    corrected = country.derivation_inputs(plant.CORRECTION)
    marked = frame[frame.Derivation.eq(plant.CORRECTION)].droplevel('v')
    assert len(corrected) == len(marked) == 1
    assert corrected.index.equals(marked.reorder_levels(corrected.index.names).index)
    assert corrected.y3_hhid.ne(corrected.y3_hhid.map(plots.derive_corrected_y3_hhid)).all()
    conflicts = country.derivation_inputs(conflict)
    short = frame.xs('short rains', level='season').reset_index()
    early = short[short.t < '2019-20']
    assert len(early) == 7655 and early.season_year.count() == 7612
    assert (early.season_year.isna() == early.set_index(['t', 'i']).index.isin(conflicts.index)).all()
    assert frame.season_year.count() == 7612


@pytest.mark.requires_s3
def test_all_six_country_slices(released, monkeypatch):
    from lsms_library.null_index_audit import NullIndexKeyError, NullIndexKeyWarning

    country, frame = released
    monkeypatch.setenv('LSMS_READ_STRICT', '1')
    assert set(frame.index.get_level_values('t')) == set(country.waves)
    for wave in country.waves:
        if wave == '2014-15':
            # 201 Extended rows have no cluster identifier in sample.
            report = r"Tanzania/plantings: .*level 'v'.*201 NaN row"
            with pytest.raises(NullIndexKeyError, match=report):
                ll.Country('Tanzania').plantings(waves=[wave])
            with monkeypatch.context() as ordinary, pytest.warns(NullIndexKeyWarning, match=report):
                ordinary.delenv('LSMS_READ_STRICT')
                part = ll.Country('Tanzania').plantings(waves=[wave])
        else:
            part = ll.Country('Tanzania').plantings(waves=[wave])
        expected = frame[frame.index.get_level_values('t') == wave]
        pd.testing.assert_frame_equal(part.sort_index(), expected.sort_index(), check_exact=True)


@pytest.mark.requires_s3
def test_feature_preserves_every_column_including_empty_area_fields(released):
    _, frame = released
    feature = ll.Feature('plantings')(['Tanzania'])
    assert feature.index.names == ['country', 't', 'v', 'i', 'plot_id', 'j', 'season', 'planting_obs']
    assert len(feature) == len(frame) and feature.index.is_unique
    rows = feature.xs('Tanzania', level='country').reorder_levels(frame.index.names)
    assert set(frame.columns).issubset(rows.columns)
    pd.testing.assert_frame_equal(rows[frame.columns].sort_index(), frame.sort_index(),
                                  check_dtype=False, check_index_type=False, check_exact=True)
