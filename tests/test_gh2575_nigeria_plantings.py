"""Nigeria's planting answers, including crops with no harvest (#2575).

Reconstruct each source block separately. In particular, a test on the
field/tree union alone would miss answers moved from 11F to 11G.
"""
import json

import pandas as pd
import pytest

import lsms_library as ll
from lsms_library.countries.Nigeria._ import plantings as p
from lsms_library.local_tools import (code_label_map, format_id, get_dataframe,
                                      scan_script_data_refs, source_fingerprint)
from lsms_library.paths import countries_root

ROOT = countries_root() / 'Nigeria'
PP = ['2010Q3', '2012Q3', '2015Q3', '2018Q3', '2023Q3']
DRY = ['2011Q1', '2013Q1']
FOLDERS = ['2010-11', '2012-13', '2015-16', '2018-19', '2023-24']
PLOT = ['i', 'plot_id']
OMITTED = 'Nigeria::plantings::no-dry-planting-line'


def _file(n, section, phase='planting'):
    name = f'sect{section}_{phase}w{n}.dta.dvc'
    sidecar, = (ROOT / FOLDERS[n - 1] / 'Data').rglob(name)
    return sidecar.with_suffix('')


def test_every_planting_and_screen_file_participates_in_cache_invalidation():
    required = {_file(n, '11f') for n in range(1, 6)}
    required.update(_file(n, block) for n, block in
                    enumerate(['11b', '11b1', '11b1', '11b1', '11a1'], 1))
    required.update(_file(n, '11g') for n in (1, 2))
    required.update(_file(n, 'a1', 'harvest') for n in (1, 2))
    paths = scan_script_data_refs(ROOT / '_/plantings.py')
    assert {(ROOT / '_' / s).resolve() for s in paths if s.endswith('.dta')} == required


def test_field_and_tree_positions_keep_conflicts_and_blank_pairs():
    cols = ['hhid', 'plotid', 'cropid', 'cropcode']
    f = pd.DataFrame([[10, 1, 4, None], [10, 1, 2, 1121], [10, 1, 1, 1080]], columns=cols)
    g = pd.DataFrame([[10, 1, 2, 1123], [10, 1, 4, None], [10, 1, 1, 1080]], columns=cols)
    f['CropAreaReported'] = [2., 3., 4.]
    g['TreeAreaReported'] = [6., 8., 10.]
    first = '../2012-13/Data/Post Planting Wave 2/Agriculture/sect11f_plantingw2.dta'
    other = first.replace('11f', '11g')
    combined = p._pair(f, g, first, other)
    out = p._identify(combined, {1121: 'Yam', 1123: 'Yam', 1080: 'Maize'})
    assert len(out) == 4
    blank, = out.loc[out.UncodedPair].itertuples()
    assert (blank.j, blank.CropAreaReported, blank.TreeAreaReported) == ('unknown_crop', 2, 8)
    same, = out.loc[out.j == 'Maize'].itertuples()
    assert (same.Source, same.CropAreaReported, same.TreeAreaReported) == ('11F+11G', 4, 10)
    clash = out.loc[out.CropCodeConflict].set_index('Source')
    assert clash.j.tolist() == ['Yam', 'Yam']
    for block, path, row in [('11F', first, 1), ('11G', other, 0)]:
        ref = source_fingerprint(ROOT / '_' / path)
        assert clash.loc[block, 'planting_obs'] == f'reported:crop_id:2/row:{ref}:{row}'


def test_only_known_units_convert_and_only_the_upper_tail_is_withheld():
    table = pd.DataFrame({
        'CropAreaReported': [0, 1, 1, 100, 100.1, 1000, 1001, 1, 1, None],
        'CropAreaUnitCode': [5, 5, 7, 6, 6, 6, 6, 1, 8, 5],
    })
    p._areas(table, 'Crop', 'CropAreaPlanted')
    expected = pd.Series([0, .404686, .0001, 100, 100.1, 1000, None, None, None, None],
                         name='CropAreaPlanted', dtype='Float64')
    pd.testing.assert_series_equal(table.CropAreaPlanted, expected, check_exact=True)
    assert table.index[table.CropAreaOver100Ha].tolist() == [4, 5, 6]
    assert table.index[table.CropAreaWithheld].tolist() == [6]
    assert table.CropAreaOver100Ha.iloc[7:].isna().all()
    assert table.CropAreaUnit.iloc[8] == 'other specify'
    assert table.CropAreaReported.iloc[6] == 1001


def test_stand_is_not_inferred_from_other_or_a_neighbour():
    df = pd.DataFrame({'t': ['2010Q3'] * 8 + ['2023Q3'] * 2, 'i': 'h', 'plot_id': 'p',
                       'season': 'post-planting', 'StandCode': [1, 2, 3, 4, 5, 6, 7, None, 1, 1]})
    p._stands(df)
    assert df.Stand.iloc[:7].tolist() == [
        'Monocropping', 'Inter-cropping', 'Relay cropping', 'Mixed cropping',
        'Alley cropping', 'Strip cropping', 'Other (specify)']
    assert df.Stand.iloc[-1] == 'Pure stand'
    assert df.intercropped.iloc[:6].tolist() == [False, True, True, True, True, True]
    assert df.intercropped.iloc[6:8].isna().all()
    assert df.BothStandTypes.tolist() == [True] * 8 + [False] * 2


def test_dry_slots_include_zeros_repeats_and_unanswered_yes():
    fields = ['sa1q26', 'sa1q27', 'sa1q28a', 'sa1q28b', 'sa1q29a', 'sa1q32', 'sa1q33',
              'sa1q34a', 'sa1q34b', 'sa1q35a', 'sa1q38a', 'sa1q38b', 'sa1q38c',
              'sa1q38d', 'sa1q38e']
    forms = pd.DataFrame(index=[7, 2, 9, 3, 5, 8], columns=fields, dtype='float64')
    forms['hhid'], forms['plotid'] = 1, forms.index
    forms['sa1q26'] = [2, 1, None, 2, None, 1]
    forms.loc[9, 'sa1q28a'] = 0
    forms.loc[3, 'sa1q28b'] = 1
    forms.loc[8, ['sa1q27', 'sa1q32', 'sa1q38e']] = [1080, 1, 1080]
    rows = pd.concat(p._dry_slots(forms, '2011Q1'))
    assert rows.index.tolist() == [2, 9, 3, 8, 8, 8]
    assert rows[rows.DryYesWithoutDetail.eq(True)].index.tolist() == [2, 8]
    assert rows.loc[8, '_slot'].tolist() == ['slot:1', 'slot:2', 'slot:7']
    assert p.dry_forms_without_plantings(forms, '2011Q1').index.tolist() == [7, 5]


def _read(n, section, t, phase='planting'):
    raw = get_dataframe(_file(n, section, phase), convert_categoricals=False, missing_codes=False)
    ids = json.loads((ROOT / '_/updated_ids.json').read_text()).get(t, {})
    return raw.assign(i=raw.hhid.map(format_id).map(lambda x: ids.get(x, x)),
                      plot_id=raw.plotid.map(format_id))


def _same(actual, expected):
    """Exact values and null masks, without displaying respondent records."""
    assert len(actual) == len(expected)
    a, b = actual.reset_index(drop=True), expected.reset_index(drop=True)
    assert a.isna().equals(b.isna())
    assert a[a.notna()].eq(b[b.notna()]).fillna(False).all()


def _match(served, raw, keys, columns):
    """Match all source keys in both directions before comparing any answer."""
    wanted = raw.set_index(keys)
    got = served.set_index(keys)
    assert wanted.index.is_unique and got.index.is_unique
    assert len(got) == len(wanted) and got.index.isin(wanted.index).all()
    got = got.reindex(wanted.index)
    for output, answer in columns.items():
        _same(got[output], wanted[answer])
    return got


@pytest.fixture(scope='module')
def survey():
    return ll.Country('Nigeria')


@pytest.fixture(scope='module')
def roster(survey):
    return survey.plantings().reset_index()


@pytest.mark.requires_s3
def test_all_seven_visits_keep_their_crop_names_and_sample_clusters(survey, roster):
    from lsms_library.country import grain_reports

    assert roster.groupby('t').size().to_dict() == {
        '2010Q3': 11964, '2011Q1': 637, '2012Q3': 12248, '2013Q1': 636,
        '2015Q3': 11830, '2018Q3': 15363, '2023Q3': 10606}
    assert not grain_reports('Nigeria', 'plantings')
    assert roster.loc[roster.t.isin(PP), 'season'].eq('post-planting').all()
    assert roster.loc[roster.t.isin(DRY), 'season'].eq('dry').all()
    assert roster[['PlotAreaPlanted', 'AreaUnit']].isna().all().all()
    assert str(roster.PlotAreaPlanted.dtype) == 'Float64'
    assert str(roster.AreaUnit.dtype) == 'string'
    assert str(roster.CropCode.dtype) == 'Int64'
    assert str(roster.intercropped.dtype) == 'boolean'
    assert not roster.v.isna().any()
    sample = survey.sample().reset_index().set_index(['t', 'i'])
    expected_v = sample.v.reindex(pd.MultiIndex.from_frame(roster[['t', 'i']]))
    _same(roster.v, expected_v)
    codes = code_label_map('harmonize_food', [str(ROOT / '_')], value='Preferred Label')
    _same(roster.j, roster.CropCode.map(codes).fillna('unknown_crop'))
    assert roster.j.eq('unknown_crop').sum() == 133
    assert roster.loc[roster.CropCode.eq(9996), 'j'].eq('Other Crop').sum() == 14
    assert roster.ScreenConflict.sum() == 170
    assert roster.MissingScreen.sum() == 154
    assert (~roster.ScreenFormPresent).sum() == 98
    _same(roster.ScreenConflict, ~roster.PlantingScreen)
    _same(roster.MissingScreen, roster.PlantingScreen.isna())
    assert roster.OffRoute.sum() == 47
    plots = roster[roster.BothStandTypes].drop_duplicates(['t', *PLOT])
    assert plots.groupby('t').size().to_dict() == {
        '2010Q3': 90, '2011Q1': 5, '2012Q3': 50, '2013Q1': 4, '2015Q3': 56}


@pytest.mark.requires_s3
@pytest.mark.parametrize('n,t', enumerate(PP, 1))
def test_each_post_planting_source_projects_back_to_its_own_lines(n, t, roster):
    rows = roster.loc[roster.t == t].copy()
    rows['position'] = rows.planting_obs.str.split('/row:', regex=False).str[0]
    section, gate = [('11b', 's11bq16'), ('11b1', 's11b1q27'), ('11b1', 's11b1q27'),
                     ('11b1', 's11b1q27'), ('11a1', 's11aq4')][n - 1]
    screens = _read(n, section, t).set_index(PLOT)
    assert screens.index.is_unique
    keys = pd.MultiIndex.from_frame(rows[PLOT])
    assert (rows.ScreenFormPresent == keys.isin(screens.index)).all()
    _same(rows.PlantingScreen, screens[gate].reindex(keys).map({1: True, 2: False}))
    keys = [*PLOT, 'position']
    if n <= 2:
        assert rows.Source.isin(['11F', '11G', '11F+11G']).all()
        assert rows.UncodedPair.sum() == (9 if n == 1 else 0)
        assert rows.CropCodeConflict.sum() == (0 if n == 1 else 10)
        _same(rows.CropCodeConflict, rows.duplicated(keys, keep=False))
        _same(rows.UncodedPair, rows.CropCode.isna() & rows.Source.eq('11F+11G'))
        assert rows.loc[rows.Source.eq('11G'), ['StandCode', 'CropAreaReported',
                                                'CropAreaUnitCode']].isna().all().all()
        assert rows.loc[rows.Source.eq('11F'), ['TreeAreaReported', 'TreeAreaUnitCode']].isna().all().all()
    else:
        assert rows.Source.eq('11F').all()

    for source in (['11F', '11G'] if n <= 2 else ['11F']):
        raw = _read(n, source.lower(), t)
        part = rows[rows.Source.str.contains(source)]
        cols = {'CropCode': 'cropcode'}
        if n <= 3:
            raw['position'] = 'reported:crop_id:' + raw.cropid.astype('Int64').astype('string')
            if source == '11F':
                cols.update(StandCode='s11fq2', CropAreaReported='s11fq1a',
                            CropAreaUnitCode='s11fq1b')
            if source == '11G':
                cols.update(TreeAreaReported='s11gq1a', TreeAreaUnitCode='s11gq1b')
            if n == 3:
                cols.update(CropTypeCode='s11fc5', TreeAreaReported='s11fq4a',
                            TreeAreaUnitCode='s11fq4b')
        else:
            raw['position'] = 'reported:crop_code:' + raw.cropcode.astype('Int64').astype('string')
            if n == 4:
                cols.update(CropTypeCode='s11fq0', StandCode='s11fq2a', percent_planted='s11fq1',
                            TreePercentPlanted='s11fq4')
            else:
                cols.update(CropTypeCode='s11fq2', StandCode='s11fq4', percent_planted='s11fq3',
                            TreePercentPlanted='s11fq14')
            raw['orchard'] = raw['s11fq4aa' if n == 4 else 's11fq13'].map({1: True, 2: False})
            cols['Orchard'] = 'orchard'
        got = _match(part, raw, keys, cols)
        ref = source_fingerprint(_file(n, source.lower()))
        token = raw.position.copy()
        if n <= 2:
            clash = got.CropCodeConflict.reset_index(drop=True)
            ordinals = raw.index[clash].astype(str)
            token.loc[clash] = token[clash] + '/row:' + ref + ':' + ordinals
        _same(got.planting_obs, token)
        if n == 1:
            prefix = 'Crop' if source == '11F' else 'Tree'
            written = raw['s' + source.lower() + 'q1c'].fillna('').str.strip().ne('')
            _same(got[prefix + 'AreaWriteIn'], written)


@pytest.mark.requires_s3
@pytest.mark.parametrize('n,t', enumerate(DRY, 1))
def test_every_dry_slot_and_all_omitted_plot_screens(n, t, roster, survey):
    a1 = _read(n, 'a1', t, phase='harvest')
    rows = roster.loc[roster.t == t]
    assert rows.Source.eq('A1').all()
    a1['main'] = a1.sa1q26.map({1: True, 2: False})
    a1['another'] = a1.sa1q32.map({1: True, 2: False})
    plots = rows.drop_duplicates(PLOT)
    assert plots.DryOtherScreen.count() == (444 if n == 1 else 368)
    assert plots.DryOtherScreen.sum() == (146 if n == 1 else 141)
    assert rows.loc[rows.planting_obs != 'slot:1', 'DryOtherScreen'].fillna(False).all()
    _same(rows.OffRoute, ~rows.PlantingScreen)
    crop_codes = ['sa1q27', 'sa1q33', 'sa1q38a', 'sa1q38b', 'sa1q38c', 'sa1q38d', 'sa1q38e']
    used = pd.Series(False, index=a1.index)
    for slot, crop in enumerate(crop_codes, start=1):
        part = rows.loc[rows.planting_obs.eq(f'slot:{slot}')]
        cols = {'CropCode': crop, 'PlantingScreen': 'main', 'DryOtherScreen': 'another'}
        keep = a1[crop].notna()
        if slot <= 2:
            if slot == 1:
                screen, area, unit, method = 'sa1q26', 'sa1q28a', 'sa1q28b', 'sa1q29'
            else:
                screen, area, unit, method = 'sa1q32', 'sa1q34a', 'sa1q34b', 'sa1q35'
            if n == 1:
                method += 'a'
            cols.update(CropAreaReported=area, CropAreaUnitCode=unit, StandCode=method)
            details = a1[[crop, area, unit, method]].notna().any(axis=1)
            keep = details | a1[screen].eq(1)
            a1['empty'] = ~details
            cols['DryYesWithoutDetail'] = 'empty'
        else:
            assert part[['StandCode', 'CropAreaReported', 'CropAreaUnitCode']].isna().all().all()
        used |= keep
        a1['repeat'] = a1[crop_codes[:slot - 1]].eq(a1[crop], axis=0).any(axis=1)
        cols['RepeatedDryCrop'] = 'repeat'
        _match(part, a1.loc[keep], PLOT, cols)

    assert rows.RepeatedDryCrop.sum() == (3 if n == 1 else 52)
    assert rows.DryYesWithoutDetail.sum() == (8 if n == 1 else 0)
    assert rows.OffRoute.sum() == (15 if n == 1 else 0)
    assert a1.loc[~used, 'sa1q32'].isna().all()
    only_screens = survey.derivation_inputs(OMITTED, wave=t)
    assert len(only_screens) == (5835 if n == 1 else 5751)
    assert only_screens.sa1q26.eq(2).sum() == (5696 if n == 1 else 5704)
    assert only_screens.sa1q26.isna().sum() == (139 if n == 1 else 47)
    # No free text, interviewer details, geography or household fields beyond keys.
    method = 'a' if n == 1 else ''
    allowed = {*crop_codes, 'sa1q26', 'sa1q28a', 'sa1q28b', 'sa1q29' + method,
               'sa1q32', 'sa1q34a', 'sa1q34b', 'sa1q35' + method}
    assert set(only_screens.columns) == allowed
    assert all(pd.api.types.is_numeric_dtype(dtype) for dtype in only_screens.dtypes)
    assert list(only_screens.index.names) == ['t', 'i', 'plot_id']
    _match(only_screens.reset_index(), a1.loc[~used], PLOT, {x: x for x in allowed})


@pytest.mark.requires_s3
@pytest.mark.parametrize('prefix,converted,count,zeros,native,large,withheld', [
    ('Crop', 'CropAreaPlanted', 33379, 98, 6521, 46, 16),
    ('Tree', 'TreeAreaHa', 3172, 209, 568, 6, 4)])
def test_areas_are_reported_or_physically_converted(roster, prefix, converted, count, zeros,
                                                    native, large, withheld):
    amount = roster[prefix + 'AreaReported']
    code = roster[prefix + 'AreaUnitCode']
    labels = {1: 'heaps', 2: 'ridges', 3: 'stands', 4: 'plots', 5: 'acres',
              6: 'hectares', 7: 'square metres', 8: 'other specify'}
    _same(roster[prefix + 'AreaUnit'], code.map(labels))
    assert amount.count() == count
    assert amount.eq(0).sum() == zeros
    direct = amount * code.map({5: .404686, 6: 1., 7: .0001}).astype('Float64')
    assert direct.count() == native
    _same(roster[converted], direct.mask(direct > 1000))
    _same(roster[prefix + 'AreaOver100Ha'], direct.gt(100))
    _same(roster[prefix + 'AreaWithheld'], direct.gt(1000))
    assert direct.gt(100).sum() == large
    assert direct.gt(1000).sum() == withheld


@pytest.mark.requires_s3
def test_method_and_percentages_have_separate_denominators(roster):
    code = roster.StandCode
    assert code.count() == 58362 and code.eq(7).sum() == 9
    _same(roster.intercropped, code.map({1: False, 2: True, 3: True, 4: True, 5: True, 6: True}))
    assert roster.loc[code.eq(7), 'Stand'].eq('Other (specify)').all()
    assert roster.loc[roster.t.eq('2015Q3'), 'CropTypeCode'].isna().sum() == 43
    assert roster.percent_planted.count() == 24389
    assert roster.TreePercentPlanted.count() == 623
    assert roster.TreeShareMissing.sum() == 147
    assert roster.TreeShareAfterNo.sum() == 32
    assert roster.loc[roster.TreeShareAfterNo, 'OffRoute'].all()
    tree = roster[roster.t.isin(PP[-2:]) & roster.CropTypeCode.eq(2)]
    assert tree[['percent_planted', 'StandCode', 'Stand', 'intercropped']].isna().all().all()
    _same(tree.TreeShareMissing, tree.Orchard & tree.TreePercentPlanted.isna())
    _same(tree.TreeShareAfterNo, ~tree.Orchard & tree.TreePercentPlanted.notna())
    for t, count in [('2018Q3', 3087), ('2023Q3', 1276)]:
        crop = roster[roster.t.eq(t) & roster.CropTypeCode.eq(1)]
        assert crop.TreePercentPlanted.isna().all()
        assert crop.groupby(PLOT).percent_planted.sum(min_count=1).gt(102).sum() == count


@pytest.mark.requires_s3
def test_all_quarters_and_warm_reads_preserve_the_whole_country_table(survey, roster):
    expected = survey.plantings()
    assert expected.index.is_unique and len(expected) == len(roster) == 63284
    assert len(survey.waves) == 10
    for quarter in survey.waves:
        part = expected.loc[expected.index.get_level_values('t') == quarter]
        got = survey.plantings(waves=[quarter])
        pd.testing.assert_frame_equal(part.sort_index(), got.sort_index(), check_exact=True)
    pd.testing.assert_frame_equal(expected, ll.Country('Nigeria').plantings(), check_exact=True)
