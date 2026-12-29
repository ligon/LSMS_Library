"""Original stand, share and crop-area reports in Burkina Faso, Mali and Niger."""
import pandas as pd
import pytest
import yaml

import lsms_library as ll
from lsms_library.countries.Mali._.eaci_plantings import CHANGES, derive_later_crop
from lsms_library.countries.Niger._.ecvma_plantings import (
    RAIN11, derive_occupied_area, no_planting_line)
from lsms_library.ehcvm_plantings import finish, section16, source_rows, uncoded_16c
from lsms_library.local_tools import (
    _collect_file_paths_from_block, get_dataframe, scan_script_data_refs, source_fingerprint)
from lsms_library.paths import countries_root


WEST = ['Burkina_Faso', 'Mali', 'Niger']
OTHER_EHCVM = ['Benin', 'CotedIvoire', 'Guinea-Bissau', 'Senegal', 'Togo']


def _synthetic(tmp_path):
    codes = pd.DataFrame({
        'grappe': [1] * 7, 'menage': [1, 1, 1, 1, 1, 2, 3],
        'vague': [1, 1, 1, 1, 1, 2, 1],
        's16cq02': [1] * 7, 's16cq03': [1, 1, 1, 1, 2, 1, 1],
        's16cq04': [None, 10, 10, 11, 10, 12, 13],
        's16cq07': [None, 2, 2, 1, 2, 6, None],
        's16cq08': [None, 55, 60, None, 0, 40, None]})
    path = tmp_path / 'crop.dta'
    path.with_suffix('.dta.dvc').write_text('outs: []\n')
    codes['SourceObservation'] = source_rows(path, codes.index)
    labels = codes.copy()
    labels['s16cq07'] = pd.Series([None, 'mixed', 'mixed', 'pure', 'mixed', '6', None])
    parcels = pd.DataFrame({'grappe': [1] * 4, 'menage': [1, 1, 2, 3],
                            's16Aq00': [1, 1, 1, 0]})
    return codes, labels, parcels


def _build(codes, labels, parcels, country='Niger'):
    return section16(
        codes, labels, parcels, country=country, wave='2018-19',
        household=codes.menage.astype('string'), crop=codes.s16cq04.astype('Int64').astype('string'))


def test_partial_excess_preserves_original_positions_and_answers(tmp_path):
    frame = finish(_build(*_synthetic(tmp_path)), country='Niger').reset_index()
    assert len(frame) == 6
    assert frame.SourceObservation.str.endswith(':1').sum() == 1
    assert frame.SourceObservation.str.rsplit(':', n=1).str[-1].tolist() == list('123456')
    assert frame.planting_obs.iloc[:2].tolist() == [
        'reported:crop_code:10/' + pos for pos in frame.SourceObservation.iloc[:2]]
    assert frame.planting_obs.iloc[3] == 'reported:crop_code:10'
    for name in ['SharesOver100', 'PartialShares', 'BothStandTypes', 'RepeatedCropCode']:
        assert frame[name].iloc[:3].all()
        assert not frame[name].iloc[3]
    assert frame[['SharesOver100', 'PartialShares']].iloc[-1].isna().all()
    assert frame.percent_planted.sum() == 155
    assert frame.percent_planted.iloc[3] == 0
    assert frame.StandCode.iloc[4] == 6
    assert pd.isna(frame.Stand.iloc[4]) and pd.isna(frame.intercropped.iloc[4])
    assert frame.season.iloc[4] == 'unknown_season'
    assert frame.season.iloc[3] == '2017/18'
    assert frame.ScreenConflict.iloc[-1] and not frame.PlantingScreen.iloc[-1]
    assert str(frame.PlotAreaPlanted.dtype) == 'Float64'
    assert str(frame.AreaUnit.dtype) == 'string'
    assert frame[['PlotAreaPlanted', 'AreaUnit']].isna().all().all()


def test_incomplete_evidence_does_not_invent_a_line_or_screen(tmp_path):
    codes, labels, parcels = _synthetic(tmp_path)
    frame = _build(codes, labels, parcels.iloc[:-1], 'Burkina_Faso')
    assert frame.season.eq('unknown_season').all()
    assert frame[['PlantingScreen', 'ScreenConflict']].iloc[-1].isna().all()
    assert uncoded_16c(codes).sum() == 1
    codes.loc[0, 's16cq07'] = 1
    with pytest.raises(ValueError, match='without a crop code'):
        uncoded_16c(codes)


def test_niger_plot_checks_separate_discrepancies_from_untested_keys(tmp_path):
    # Six households. One has two copies of a pure crop and another has
    # two single-crop parcels with a different problem on each parcel.
    codes = pd.DataFrame({
        'grappe': [1] * 9, 'menage': [1, 1, 1, 2, 2, 3, 4, 5, 6],
        'vague': [1] * 9, 's16cq02': [1] * 9,
        's16cq03': [1, 1, 2, 1, 2, 1, 1, 1, 1],
        's16cq04': [10, 10, 11, 10, 11, 10, 10, 10, 10],
        's16cq07': [1] * 9, 's16cq08': [None] * 9})
    path = tmp_path / 'crop.dta'
    path.with_suffix('.dta.dvc').write_text('outs: []\n')
    codes['SourceObservation'] = source_rows(path, codes.index)
    labels = codes.assign(s16cq07='pure')
    parcels = pd.DataFrame({
        'grappe': [1] * 8, 'menage': [1, 1, 2, 2, 3, 4, 5, 7],
        's16aq00': [1] * 8, 's16aq02': [1] * 8,
        's16aq03': [1, 2, 1, 2, 1, 1, 1, 1],
        's16aq07': [2, 1, 2, 1, 1.5, 0, 1, 1],
        's16aq08': [10, 11, 10, 10, 10, None, 10, 10]})

    def build(plots):
        return section16(
            codes, labels, plots, country='Niger', wave='2021-22',
            household=codes.menage.astype('string'), crop=codes.s16cq04.astype('string'))

    result = build(parcels)
    assert len(result) == len(codes)
    assert result.SourceObservation.equals(codes.SourceObservation)
    assert result.SharesOver100.isna().all()
    assert result.CropCountMismatch.equals(
        pd.Series([False, False, False, True, False, None, None, False, None], dtype='boolean'))
    assert result.PrincipalCropAbsent.equals(
        pd.Series([False, False, False, False, True, False, None, False, None], dtype='boolean'))
    assert result.HouseholdPlotConflict.equals(
        pd.Series([True, True, True, True, True, None, None, False, None], dtype='boolean'))
    # One untestable key in an otherwise known affected household.
    missing_plot = build(parcels.drop(index=1))
    assert missing_plot.HouseholdPlotConflict.iloc[:3].all(skipna=False)
    assert pd.isna(missing_plot.CropCountMismatch.iloc[2])
    wrong_gate = build(parcels.assign(s16aq00=2))
    assert wrong_gate.CropCountMismatch.isna().all()
    with pytest.raises(pd.errors.MergeError):
        build(pd.concat([parcels, parcels.iloc[:1]]))


def _sources(country, wave):
    base = countries_root() / country / wave
    script = base / '_' / 'plantings.py'
    if script.is_file():
        return [(script.parent / ref).resolve() for ref in scan_script_data_refs(script)
                if ref.endswith('.dta')]
    table = yaml.safe_load((base / '_' / 'data_info.yml').read_text(encoding='utf-8'))['plantings']
    return [base / 'Data' / ref for ref in _collect_file_paths_from_block(table)]


def test_scope_and_all_declared_source_references(tmp_path):
    for country in OTHER_EHCVM:
        with pytest.raises(ValueError, match='No reviewed EHCVM'):
            _build(*_synthetic(tmp_path), country)
        assert 'plantings' not in ll.Country(country, preload_panel_ids=False).data_scheme
    expected = {'Burkina_Faso': [1, 2, 4], 'Mali': [3, 1, 2, 2], 'Niger': [2, 1, 2, 2]}
    for country, counts in expected.items():
        assert len(COUNTS[country]) == len(counts)
        for wave, size in zip(COUNTS[country], counts):
            sources = _sources(country, wave)
            assert len(set(sources)) == size
            assert all(source_fingerprint(item).startswith('dvc:') for item in sources)


def test_mali_followup_needs_both_crops_and_the_correct_slot():
    # One household, two parcels. An addition to one and a replacement
    # on the other. The remaining slots and second records do not qualify.
    rows = []
    for plot in [1, 2]:
        rows.append(dict(Source='1C', s1cq01=1, s1cq02=plot, s1cq03=10))
        for code in [10, 11, 12, 13, 14, 15, 16]:
            rows.append(dict(Source='1E', s1eq01=1, s1eq02=plot, s1eq03b=code))
    for plot, old, gate, slot, new, named in [
        (1, 10, 4, 's1dq06d', 11, True), (2, 10, 3, 's1dq07b', 12, True),
        (1, 10, 4, 's1dq07d', 13, True), (1, 99, 3, 's1dq07d', 14, True),
        (1, 10, 3, 's1dq07d', 15, False), (1, 10, 1, 's1dq06b', 16, True),
        (1, 10, 4, 's1dq06b', 10, True), (1, 10, 4, 's1dq06b', 17, True),
    ]:
        row = dict(Source='1D', s1dq01=1, s1dq02=plot, s1dq03b=old, s1dq05=gate)
        row.update({s + '_named': False for s in CHANGES})
        row[slot] = new
        row[slot + '_named'] = named
        rows.append(row)
    frame = pd.DataFrame(rows)
    frame['i'] = 'one'
    frame.index.name = 'SourceObservation'
    supported = derive_later_crop(frame)
    found = supported.join(frame[['s1eq02', 's1eq03b']])
    assert set(found.itertuples(index=False, name=None)) == {(4, 10, 1, 11), (3, 10, 2, 12)}


def test_niger_conversion_keeps_scope_zeros_and_weaker_evidence():
    area = pd.Series([20_000, 20_000, 0, 0, 150, 99, 999, 9998, 9999, 999998, 999999, None],
                     dtype='Float64')
    stand = pd.Series([1, 2, 1, 2, 9, 1, 2, 1, 1, 1, 1, 1], dtype='Int64')
    rain11 = derive_occupied_area('2011-12', stand, area)
    rain14 = derive_occupied_area('2014-15', stand, area)
    for frame in (rain11, rain14):
        assert frame.CropAreaPlanted.dropna().iloc[:2].tolist() == [2, 0]
        assert frame.SharedStandAreaHa.dropna().iloc[:2].tolist() == [2, 0]
        assert not (frame.CropAreaPlanted.notna() & frame.SharedStandAreaHa.notna()).any()
        assert frame.iloc[4][['CropAreaPlanted', 'SharedStandAreaHa']].isna().all()
        assert frame.CropAreaPlanted.iloc[8] == pytest.approx(0.9999)
        assert frame.iloc[-1].isna().all()
    assert area[rain11.AreaInferredMissing].tolist() == [9998, 999999]
    assert area[rain14.AreaInferredMissing].tolist() == [99, 999, 999998, 999999]
    assert area[rain14.AreaWeakInference].tolist() == [99]
    assert not rain11.AreaWeakInference.any()


def test_bare_no_excludes_neither_conflicting_answers_nor_zeros():
    raw = pd.DataFrame({'as02bq04': [1, 2, 2, 2, 2],
                        'as02bq06': [None, None, 5, None, None],
                        'as02bq07': [None, None, None, 1, None],
                        'as02bq08': [None, None, None, None, 0]})
    assert no_planting_line(RAIN11, raw).tolist() == [False, True, False, False, False]


# Held files. The two later Mali percentages belong to separate follow-up
# observations. Totals of shares here count answers, never square metres.
# Per wave: retained lines, pure answers, mixed answers, reported shares,
# missing cluster, positions on keys above 100, positions on partial keys.
COUNTS = {
    'Burkina_Faso': {
        '2014': (31875, 20813, 10971, 31849, 69, 1071, 6),
        '2018-19': (15593, 9712, 5875, 5875, 0, 0, 0),
        '2021-22': (25173, 18796, 6377, 6377, 0, 5, 16)},
    'Mali': {
        '2014-15': (10000, 9081, 915, 919, 0, 10, 2),
        '2017-18': (24457, 22716, 1495, 24211, 0, 0, 2),
        '2018-19': (7992, 6697, 1295, 1295, 0, 0, 0),
        '2021-22': (7247, 6149, 1098, 1098, 0, 0, 0)},
    'Niger': {
        '2011-12': (13480, 2769, 10665, 0, 146, 0, 0),
        '2014-15': (10743, 1655, 9079, 0, 0, 0, 0),
        '2018-19': (13719, 2099, 11618, 11617, 0, 0, 2),
        '2021-22': (12933, 2263, 10670, 10670, 0, 2727, 460)}}


# Compare every original numeric planting response at its physical file
# position. This independently checks filtering, the DVC-backed identity
# and exact zeros and blanks even where crop keys repeat.
QUESTIONS = {
    'emc2014_agri_caracteristiques_cultures': ('Y04B', 'Y03', 'Y05', None),
    'EACICULTURE_p1': ('s1cq03', 's1cq05', 's1cq06', None),
    'EACIS1E_p2': ('s1eq03b', 's1eq07', 's1eq08', None),
    'eaci17_s11cp1': ('s11cq03', 's11cq06', 's11cq07', None),
    'ecvmaas2b_p1': ('as02bq06', 'as02bq07', None, 'as02bq08'),
    'ECVMA2_AS2BP1': ('AS02BQ06', 'AS02BQ07', None, 'AS02BQ08'),
    'ecvmaas3b_p1': ('as03bq07', 'as03bq08', None, None),
    '16C': ('s16cq04', 's16cq07', 's16cq08', None)}


def _check_raw(country, wave, frame):
    seen = 0
    for file in _sources(country, wave):
        kind = '16C' if file.name.startswith('s16c_me_') else file.stem
        if kind not in QUESTIONS:
            continue
        prefix = 'row:' + source_fingerprint(file) + ':'
        rows = frame.loc[frame.SourceObservation.str.startswith(prefix)]
        seen += len(rows)
        raw = get_dataframe(file, convert_categoricals=False, missing_codes=False)
        crop, stand, share, area = QUESTIONS[kind]
        positions = rows.SourceObservation.str.removeprefix(prefix).astype(int)
        assert positions.is_unique
        if kind == 'EACIS1E_p2':
            assert len(rows) == 6
        else:
            # EMC and 16C select the recorded line and code respectively.
            # In ECVMA all retained lines have either a stand or a crop.
            if kind == 'emc2014_agri_caracteristiques_cultures':
                included = raw.Y01.notna()
                assert raw.loc[~included, 'Y05'].isna().all()
            else:
                included = raw[crop].notna() | raw[stand].notna()
            assert len(positions) == included.sum()
            assert included.iloc[positions].all()
        selected = raw.iloc[positions].reset_index(drop=True)
        for source, served in zip((crop, stand, share, area),
                                  ('CropCode', 'StandCode', 'percent_planted', 'CropAreaReported')):
            if source:
                left = selected[source].astype('Float64')
                right = rows[served].reset_index(drop=True).astype('Float64')
                assert left.equals(right)
        if kind == 'ecvmaas3b_p1':
            decoded = get_dataframe(file, convert_categoricals=False).iloc[positions]
            assert decoded.as03bq05.reset_index(drop=True).astype('Int64').equals(
                rows.Subparcel.reset_index(drop=True))
        if kind == '16C' and country == 'Niger' and wave == '2021-22':
            assert selected.duplicated().sum() == 38
    assert seen == len(frame)


@pytest.mark.requires_s3
@pytest.mark.parametrize('country', WEST)
def test_each_question_and_sample_join(country):
    api = ll.Country(country)
    frame = api.plantings()
    assert frame.index.is_unique and frame.SourceObservation.is_unique
    assert frame.index.names == ['i', 't', 'v', 'plot_id', 'j', 'season', 'planting_obs']
    assert frame[['PlotAreaPlanted', 'AreaUnit']].isna().all().all()
    for name, dtype in {'Source': 'string', 'SourceObservation': 'string', 'CropCode': 'Int64',
                        'StandCode': 'Int64', 'Stand': 'string', 'PlotAreaPlanted': 'Float64',
                        'AreaUnit': 'string', 'percent_planted': 'Float64',
                        'intercropped': 'boolean'}.items():
        assert str(frame[name].dtype) == dtype
    assert frame.StandCode.map({1: False, 2: True}).astype('boolean').equals(frame.intercropped)
    flat = frame.reset_index()
    assert not flat[['t', 'i', 'plot_id', 'j', 'season', 'planting_obs']].isna().any().any()
    expected_v = flat[['t', 'i']].join(api.sample().v, on=['i', 't'], validate='many_to_one').v
    assert flat.v.astype('string').equals(expected_v.astype('string'))
    assert set(flat.t) == set(COUNTS[country])
    for wave, subset in flat.groupby('t', observed=True):
        mixed = subset.intercropped
        assert (len(subset), (~mixed).sum(), mixed.sum(), subset.percent_planted.count(),
                subset.v.isna().sum(), subset.SharesOver100.sum(),
                subset.PartialShares.sum()) == COUNTS[country][wave]
        _check_raw(country, wave, subset)
        # Read from the country cache after the full build.
        piece = api.plantings(waves=[wave])
        pd.testing.assert_frame_equal(
            piece, frame.loc[frame.index.get_level_values('t') == wave], check_exact=True)


def _match_harvest(api, lines, *, farm_sales=None):
    harvest = api.crop_production(waves=sorted(lines.t.unique())).reset_index().set_index('production_obs')
    if farm_sales is None:
        shared = harvest.loc[harvest.index.isin(lines.SourceObservation)]
    else:
        farm = harvest.plot_id.eq('Farm-level')
        assert farm.sum() == farm_sales
        shared = harvest.loc[~farm]
        assert shared.index.isin(lines.SourceObservation).all()
    assert len(shared) == len(lines)
    matched = lines.set_index('SourceObservation').join(
        shared[['t', 'i', 'plot_id', 'crop']], rsuffix='_harvest', validate='one_to_one')
    for key in ('t', 'i', 'plot_id', 'j'):
        other = 'crop' if key == 'j' else key + '_harvest'
        assert matched[key].astype('string').equals(matched[other].astype('string'))


@pytest.mark.requires_s3
def test_burkina_samples_labels_and_qualification():
    country = 'Burkina_Faso'
    api = ll.Country(country)
    table = api.plantings().reset_index()
    emc = table[table.t.eq('2014')]
    assert emc.PlotOrdinal99.sum() == 48
    assert emc.CropCode.isna().sum() == emc.j.eq('unknown_crop').sum() == 26
    assert emc.planting_obs.str.contains('/row:', regex=False).sum() == 6
    assert table.ScreenConflict.sum() == table.OffRoute.sum() == 6
    assert table.season.eq('unknown_season').sum() == 15593
    panel = table[table.SampleComponent.eq('Panel')]
    cross = table[table.SampleComponent.eq('Cross_Section')]
    assert len(panel) == 8476 and len(cross) == 16697
    assert not panel.i.isin(cross.i).any()
    assert cross.i.str.startswith('CS_').all()
    assert (~panel.RosterComplete).sum() == 171 and (~cross.RosterComplete).sum() == 218
    names = {55: 'Anacarde', 58: 'Banane douce', 64: 'Soja', 65: 'Autre (à préciser)'}
    for sample, expected in [(panel, [59, 5, 92, 38]), (cross, [130, 7, 217, 40])]:
        changed = sample.loc[sample.CropLabelSource.eq('16A.08')]
        assert changed.CropCode.value_counts().to_dict() == dict(zip(names, expected))
        assert changed.CropCode.map(names).astype('string').equals(changed.j.astype('string'))
    _match_harvest(api, pd.concat([emc, panel]))
    for key, n in [('emc-covers', 3389), ('uncoded-16c', 3936)]:
        raw = api.derivation_inputs(country + '::plantings::' + key)
        assert raw.index.is_unique and len(raw) == n
        assert not table.SourceObservation.isin(raw.index.get_level_values('SourceObservation')).any()


@pytest.mark.requires_s3
def test_mali_later_crop_change_and_repeated_interviews():
    api = ll.Country('Mali')
    table = api.plantings().reset_index()
    early = table.loc[table.Visit.eq(1)]
    follow = table.loc[table.Visit.eq(2)].set_index('SourceObservation')
    assert len(early) == 34451
    assert early.Source.value_counts().to_dict() == {'1C': 9994, '11C': 24457}
    assert len(follow) == 6 and follow.Source.eq('1E').all()
    assert follow.ChangeCode.value_counts().to_dict() == {4: 5, 3: 1}
    assert follow.intercropped.sum() == 2
    assert sorted(follow.percent_planted.dropna().tolist()) == [25, 50]
    assert table.Derivation.notna().sum() == 6
    key = 'Mali::plantings::later-crop'
    assert follow.Derivation.eq(key).all()
    raw = api.derivation_inputs(key)
    assert raw.index.is_unique
    assert raw.Source.value_counts().to_dict() == {'1C': 9994, '1D': 10059, '1E': 10018}
    added = derive_later_crop(raw)
    assert len(added) == len(follow)
    for field in ['ChangeCode', 'PreviousCropCode']:
        assert follow[field].equals(added[field].reindex(follow.index))
    assert early.loc[early.StandCode.eq(9), 'percent_planted'].count() == 4
    assert early[early.StandCode.eq(9)].intercropped.isna().all()
    assert early.Uncultivated.sum() == 8 and early.PassageCode.isna().sum() == 49
    assert early.OffRoute.sum() == 22716
    assert table.season.eq('unknown_season').sum() == 4008


@pytest.mark.requires_s3
def test_niger_areas_and_earlier_routing():
    api = ll.Country('Niger')
    table = api.plantings().reset_index()
    rain = table[table.Source.eq('2B')]
    dry = table[table.Source.eq('3B')]
    assert len(dry) == 603 and dry.season.eq('2010/11 dry').all()
    assert dry.SubparcelCode.isin([98, 99]).sum() == dry.Subparcel.isna().sum() == 5
    assert dry.Subparcel.eq(0).sum() == 11
    assert dry[['CropAreaPlanted', 'SharedStandAreaHa', 'CropAreaReported']].isna().all().all()
    assert rain.CropAreaReported.count() == 23563
    assert rain.CropAreaReported.eq(0).sum() == 887
    assert rain.CropAreaUnit.eq('m²').all()
    assert rain.AreaInferredMissing.sum() == 349 and rain.AreaWeakInference.sum() == 6
    assert rain.loc[rain.AreaWeakInference, 'CropAreaReported'].eq(99).all()
    assert rain.loc[rain.CropAreaReported.eq(9999), 'AreaInferredMissing'].tolist() == [False]
    assert rain.CropAreaPlanted.count() == 3810 and rain.SharedStandAreaHa.count() == 19384
    assert rain.CropAreaPlanted.eq(0).sum() == 204
    assert not (rain.CropAreaPlanted.notna() & rain.SharedStandAreaHa.notna()).any()
    assert rain.ScreenConflict.sum() == rain.OffRoute.sum() == 15
    assert (rain.ScreenConflict & rain.CropAreaPlanted.gt(0)).sum() == 2
    assert rain.j.eq('unknown_crop').sum() == 1
    key = 'Niger::plantings::occupied-area'
    assert rain.Derivation.eq(key).sum() == 3810 + 19384 + 349
    raw = api.derivation_inputs(key)
    assert raw.index.is_unique and len(raw) == len(rain) == 23620
    assert rain.SourceObservation.isin(raw.index.get_level_values('SourceObservation')).all()
    for wave, subset in rain.groupby('t', observed=True):
        withheld = {'2011-12': [999999, 9998], '2014-15': [999999, 999998, 999, 99]}
        reported = subset.CropAreaReported
        usable = reported.mask(reported.isin(withheld[wave])).div(10000)
        assert subset.CropAreaPlanted.equals(usable.where(subset.StandCode.eq(1)))
        assert subset.SharedStandAreaHa.equals(usable.where(subset.StandCode.eq(2)))
    bare_no = api.derivation_inputs('Niger::plantings::no-planting-line')
    assert len(bare_no) == 517 and bare_no.index.is_unique
    assert bare_no.Source.value_counts().to_dict() == {'2B': 352, '3B': 165}
    assert not table.SourceObservation.isin(bare_no.index.get_level_values('SourceObservation')).any()


@pytest.mark.requires_s3
@pytest.mark.parametrize('country, expected', [('Burkina_Faso', 3936), ('Niger', 3535)])
def test_all_16c_positions_retrievable_without_inventing_households(country, expected):
    api = ll.Country(country)
    rows = api.plantings(waves=['2021-22'])
    omitted = api.derivation_inputs(country + '::plantings::uncoded-16c')
    assert omitted.index.names == ['t', 'SourceObservation']
    assert 'i' not in omitted and {'grappe', 'menage'} <= set(omitted)
    assert omitted.index.is_unique and len(omitted) == expected
    assert omitted[['s16cq04', 's16cq07', 's16cq08']].isna().all().all()
    other = omitted.reset_index()
    combined = pd.concat([rows.SourceObservation, other.SourceObservation])
    assert combined.is_unique
    n = 0
    for source in _sources(country, '2021-22'):
        if not source.name.startswith('s16c_me_'):
            continue
        prefix = 'row:' + source_fingerprint(source) + ':'
        numeric = get_dataframe(source, convert_categoricals=False, missing_codes=False)
        within = combined.loc[combined.str.startswith(prefix)]
        assert sorted(within.str.removeprefix(prefix).astype(int)) == list(range(len(numeric)))
        part = other.loc[other.SourceObservation.str.startswith(prefix)]
        positions = part.SourceObservation.str.removeprefix(prefix).astype(int)
        selected = numeric.iloc[positions]
        for field in ['grappe', 'menage', 'vague', 's16cq02', 's16cq03']:
            left = part[field].reset_index(drop=True).astype('Float64')
            right = selected[field].reset_index(drop=True).astype('Float64')
            assert left.equals(right)
        n += len(numeric)
    assert n == len(combined)


@pytest.mark.requires_s3
def test_niger_16c_release_positions_and_share_checks():
    api = ll.Country('Niger')
    table = api.plantings().reset_index()
    assert table.season.eq('unknown_season').sum() == 6531
    rows = table.loc[table.t.eq('2021-22')]
    assert len(rows) == 12933 and rows.SourceObservation.is_unique
    assert rows.planting_obs.str.contains('/row:', regex=False).sum() == 2057
    _match_harvest(api, rows, farm_sales=553)
    keys = ['i', 'plot_id']
    flags = rows.drop_duplicates(keys)
    assert len(flags) == 5727
    assert flags.RepeatedCropCode.sum() == 554
    assert flags.BothStandTypes.sum() == 156
    assert flags.SharesOver100.sum() == 554
    assert (flags.SharesOver100 & flags.PartialShares).sum() == 28
    assert (rows.SharesOver100 & rows.PartialShares).sum() == 147
    assert (rows.SharesOver100 & rows.percent_planted.isna()).sum() == 31
    assert not rows.SharesOver100.loc[rows.FieldworkGroup.eq(2)].any()
    assert table.ScreenConflict.loc[table.t.eq('2018-19')].sum() == 2
    assert table.OffRoute.loc[table.t.eq('2018-19')].sum() == 2


@pytest.mark.requires_s3
def test_niger_reported_parcels_and_household_discrepancies():
    planted = ll.Country('Niger').plantings().reset_index()
    flags = ['CropCountMismatch', 'PrincipalCropAbsent', 'HouseholdPlotConflict']
    assert planted.loc[planted.t.ne('2021-22'), flags].isna().all().all()
    rows = planted.loc[planted.t.eq('2021-22')].copy()
    assert all(str(rows[column].dtype) == 'boolean' for column in flags)
    check = rows.CropCountMismatch
    missing = rows.PrincipalCropAbsent
    household = rows.HouseholdPlotConflict
    within = rows.RepeatedCropCode | rows.BothStandTypes | rows.SharesOver100.fillna(False)
    direct = check | missing | within

    def counts(mask):
        selected = rows.loc[mask]
        return (len(selected.drop_duplicates(['i', 'plot_id'])), len(selected), selected.i.nunique())

    assert check.isna().equals(missing.isna())
    assert counts(check.notna())[:2] == (5723, 12924)
    assert counts(check.isna())[:2] == (4, 9)
    assert counts(check) == (1654, 4027, 694)
    assert counts(missing) == (867, 965, 590)
    assert counts(check | missing) == (1865, 4243, 769)
    assert counts(within) == (683, 3043, 683)
    assert counts((check | missing) & ~within) == (1204, 1251, 769)
    assert counts(direct) == (1887, 4294, 772)
    assert counts(household) == (1963, 4377, 772)
    assert counts(household & check.isna()) == (3, 7, 2)
    assert counts(household.isna() & check.isna()) == (1, 2, 1)
    assert not rows.loc[household, 'FieldworkGroup'].ne(1).any()
    assert household.fillna(False).equals(
        rows.i.isin(rows.loc[direct, 'i']).astype('boolean'))
    uncovered = rows.i.isin(rows.loc[check.isna(), 'i']).astype(bool)
    assert household.isna().equals(uncovered & ~household.fillna(False).astype(bool))
    assert counts(household.isna()) == (2, 5, 1)
    assert counts(household | household.isna()) == (1965, 4382, 773)
    # Some mixed stands have plausible percentages despite discrepancies.
    groups = rows.groupby(['i', 'plot_id'], observed=True)
    mixed = (groups.intercropped.transform('all') & ~rows.RepeatedCropCode
             & groups.CropCode.transform('size').gt(1) & ~rows.PartialShares
             & groups.percent_planted.transform('sum').eq(100))
    assert counts(mixed)[0] == 2953
    assert counts(mixed & direct)[0] == 34
    assert counts(mixed & direct.isna())[0] == 3
    assert counts(mixed & ~household)[:2] == (2915, 7704)


@pytest.mark.requires_s3
def test_feature_preserves_required_all_missing_fields_and_exact_keys():
    canonical = ['country', 't', 'v', 'i', 'plot_id', 'j', 'season', 'planting_obs']
    combined = ll.Feature('plantings')(WEST)
    assert combined.index.names == canonical
    assert len(combined) == 173212 and combined.index.is_unique
    assert combined.intercropped.count() == 172808
    assert combined.percent_planted.count() == 93911
    assert combined.index.get_level_values('v').isna().sum() == 215
    for country in WEST:
        piece = combined.xs(country, level='country')
        direct = ll.Country(country).plantings().reorder_levels(canonical[1:])
        assert not len(piece.index.difference(direct.index))
        assert not len(direct.index.difference(piece.index))
        for column in direct.dropna(axis=1, how='all'):
            assert column in piece
            left = piece[column].reindex(direct.index)
            right = direct[column]
            assert left.isna().equals(right.isna()), column
            assert left.dropna().astype(object).equals(right.dropna().astype(object)), column
    assert combined[['PlotAreaPlanted', 'AreaUnit']].isna().all().all()
    assert str(combined.PlotAreaPlanted.dtype) == 'Float64'
    assert str(combined.AreaUnit.dtype) == 'string'
