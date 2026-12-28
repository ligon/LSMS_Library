"""Ethiopia Section 4. Compare each line to its stand and percentage at planting."""
import pandas as pd
import pytest

from lsms_library import Country, Feature, farm_participation
from lsms_library.countries.Ethiopia._ import ethiopia
from lsms_library.country import id_walk
from lsms_library.local_tools import format_id, get_dataframe
from lsms_library.paths import countries_root


KEY = ['t', 'i', 'plot_id', 'planting_obs']
WAVES = ['2011-12', '2013-14', '2015-16', '2018-19', '2021-22']
ROOT = countries_root() / 'Ethiopia'


@pytest.fixture
def stand_labels(monkeypatch):
    names = {'1': 'Pure Stand', '2': 'Mixed', '3': 'Other Land Use'}
    labels = {'pp_s4q02': names, 's4q02': names}
    monkeypatch.setattr(farm_participation, 'read_labels', lambda path: labels)


def _example(t, line, ids, **answers):
    rows = pd.DataFrame({'t': t, 'i': 'demo', 'holder_id': 'A', 'parcel_id': 'B',
                         'field_id': 'C', line: ids, **answers})
    return rows.set_index(['t', 'i', 'holder_id', 'parcel_id', 'field_id', line])


def test_planting_codes_are_local_to_section_4(stand_labels):
    frame = _example('2011-12', 'crop_code', ['86', '124', '126'],
                     StandCode=[1, 2, None], percent_planted=[17, None, 0])
    out = ethiopia.plantings(frame)
    assert list(out.index.get_level_values('j')) == [
        'Temporary Grass', 'unknown_crop', 'unknown_crop']
    assert list(out.index.get_level_values('planting_obs')) == [
        'reported:crop_code:86', 'reported:crop_code:124', 'reported:crop_code:126']
    assert ethiopia._eth_crop_label_map_for_wave('2011-12')[86] == 'Fallow Land'
    assert out.LandUseConflict.tolist() == [True, False, False]
    assert out.intercropped.array.equals(pd.array([False, True, None], dtype='boolean'))
    assert out.percent_planted.array.equals(pd.array([17, None, 0], dtype='Float64'))


def test_line_number_protects_repeated_and_missing_crop_codes(stand_labels):
    frame = _example('2021-22', 'crop_id', ['6', '2', '4'],
                     CropCode=[7, 7, None], StandCode=[1, 2, 2], percent_planted=[None, 65, 50])
    out = ethiopia.plantings(frame)
    assert out.index.is_unique
    assert list(out.index.get_level_values('planting_obs')) == [
        'reported:crop_id:6', 'reported:crop_id:2', 'reported:crop_id:4']
    assert out.index.get_level_values('j')[-1] == 'unknown_crop'
    assert out[['PlotAreaPlanted', 'AreaUnit']].isna().all(axis=None)
    assert out.percent_planted.array.equals(pd.array([None, 65, 50], dtype='Float64'))


def test_other_land_use_reports_a_percentage_without_saying_mixed(stand_labels):
    frame = _example('2013-14', 'crop_code', ['70'], StandCode=[3], percent_planted=[83])
    out = ethiopia.plantings(frame)
    assert out.Stand.item() == 'Other Land Use'
    assert out.intercropped.isna().all() and out.percent_planted.item() == 83
    with pytest.raises(ValueError, match='unknown Section 4 stand code'):
        ethiopia.plantings(frame.assign(StandCode=19))


@pytest.mark.parametrize('ids', [[None, '1'], ['1', '1']])
def test_missing_or_duplicate_source_key_stops_before_any_merge(ids):
    frame = _example('2018-19', 'crop_id', ids, CropCode=[1, 2], StandCode=2, percent_planted=50)
    with pytest.raises(ValueError, match='missing or repeated Section 4 key'):
        ethiopia.plantings(frame)


def _originals(country, t):
    """Reconstruct the native key without using the planting or harvest loader."""
    n = WAVES.index(t) + 1
    path = ROOT / t / 'Data' / f'sect4_pp_w{n}.dta'
    raw = get_dataframe(path, convert_categoricals=False, missing_codes=False)
    labels = get_dataframe(path, categories_only=True)
    holder, parcel, field = [raw[k].map(format_id) for k in ('holder_id', 'parcel_id', 'field_id')]
    household = 'household_id2' if n in (2, 3) else 'household_id'
    line = 'crop_code' if n <= 3 else 'crop_id'
    prefix = 'pp_s4q' if n <= 3 else 's4q'
    stand = raw[prefix + '02']
    frame = pd.DataFrame({
        't': t, 'i': raw[household].map(format_id),
        'plot_id': holder + '_' + parcel + '_' + field,
        'planting_obs': 'reported:' + line + ':' + raw[line].map(format_id),
        'CropCode': raw['crop_code' if n <= 3 else 's4q01b'].astype('Int64'),
        'StandCode': stand.astype('Int64'),
        'Stand': stand.map(labels[prefix + '02']).astype('string'),
        'intercropped': stand.map({1: False, 2: True}).astype('boolean'),
        'percent_planted': raw[prefix + '03'].astype('Float64'),
    })
    assert frame[KEY].notna().all(axis=None) and not frame.duplicated(KEY).any()
    assert frame.CropCode.notna().all()
    frame = frame.set_index(KEY)
    return id_walk(frame, country.updated_ids, state='raw')


@pytest.fixture(scope='module')
def roster():
    country = Country('Ethiopia')
    served = country.plantings()
    assert served.index.is_unique and len(served) == 120645
    assert not served.index.to_frame(index=False).isna().any(axis=None)
    assert set(served.index.get_level_values('season')) == {'post-planting'}
    assert served.PlotAreaPlanted.isna().all() and served.AreaUnit.isna().all()
    assert pd.api.types.is_float_dtype(served.PlotAreaPlanted)
    assert isinstance(served.AreaUnit.dtype, pd.StringDtype)
    return country, served


@pytest.mark.requires_s3
class TestPostPlanting:
    @pytest.mark.parametrize('t,n,fields,pure,mixed,shares,zeros,flags', [
        ('2011-12', 29317, 22741, 17536, 11471, 11412, 2, 282),
        ('2013-14', 29835, 22700, 17703, 12093, 12070, 0, 0),
        ('2015-16', 30341, 23229, 18313, 12028, 12028, 0, 1),
        ('2018-19', 16913, 13372, 10828, 6085, 6085, 1, 16),
        ('2021-22', 14239, 10540, 7918, 6316, 6313, 8, 4),
    ])
    def test_against_each_native_roster(self, roster, t, n, fields, pure, mixed, shares, zeros, flags):
        country, served = roster
        one = served.xs(t, level='t', drop_level=False)
        assert country.plantings(waves=[t]).sort_index().equals(one.sort_index())
        lines = one.reset_index().set_index(KEY)
        raw = _originals(country, t)
        assert lines.index.is_unique and raw.index.is_unique
        assert len(lines) == len(raw) == n and raw.index.isin(lines.index).all()
        assert lines.index.droplevel('planting_obs').nunique() == fields
        actual = lines.reindex(raw.index)
        for name in raw:
            assert actual[name].equals(raw[name]), name
        assert actual.intercropped.eq(False).sum() == pure
        assert actual.intercropped.eq(True).sum() == mixed
        assert actual.percent_planted.count() == shares
        assert actual.percent_planted.eq(0).sum() == zeros
        suspect = raw.CropCode.isin([85, 89, 99] + ([86] if t == '2011-12' else []))
        assert suspect.sum() == flags
        assert actual.LandUseConflict.equals(suspect.astype('boolean'))

    def test_source_labels_missing_from_the_shared_map(self, roster):
        _, served = roster
        rows = served.reset_index()
        first = rows[rows.t.eq('2011-12')]
        labels = {21: 'Castor Beans', 30: 'Savory', 67: 'Mustard', 68: 'Feto',
                  77: 'Tea', 122: 'Others', 124: 'unknown_crop', 126: 'unknown_crop'}
        chosen = first[first.CropCode.isin(labels)]
        assert len(chosen) == 13 and set(chosen.CropCode) == set(labels)
        assert chosen.j.eq(chosen.CropCode.map(labels)).all()
        second = rows.loc[rows.t.eq('2013-14') & rows.CropCode.eq(70)]
        assert second.j.item() == 'Green Beans'

    def test_disagreements_and_unlabelled_crops(self, roster):
        _, served = roster
        rows = served.reset_index()
        assert rows.StandCode.isna().sum() == 352
        other = rows.StandCode.eq(3)
        assert other.sum() == 2 and rows.loc[other, 'intercropped'].isna().all()
        assert rows.loc[other, 'percent_planted'].notna().all()
        assert rows.loc[rows.intercropped, 'percent_planted'].isna().sum() == 107
        assert rows.loc[~rows.intercropped, 'percent_planted'].count() == 20
        assert rows.loc[rows.LandUseConflict, 'StandCode'].count() == 50
        assert rows.loc[rows.LandUseConflict, 'percent_planted'].count() == 11
        assert rows.j.eq('unknown_crop').sum() == 3
        dispute = rows.t.eq('2011-12') & rows.CropCode.eq(86)
        assert dispute.sum() == 32 and rows.loc[dispute, 'j'].eq('Temporary Grass').all()
        field = ['t', 'i', 'plot_id']
        groups = rows.groupby(field)
        assert groups.intercropped.nunique().eq(2).sum() == 222
        shares = groups.percent_planted.sum(min_count=1)
        assert shares.lt(100).sum() == 1048 and shares.gt(100).sum() == 274
        repeated = rows.duplicated([*field, 'CropCode'], keep=False)
        assert repeated.sum() == 107
        assert rows[repeated].groupby([*field, 'CropCode']).ngroups == 53
        assert rows.loc[repeated, 'planting_obs'].str.startswith('reported:crop_id:').all()

    def test_cluster_lookup_and_feature_keep_every_line(self, roster):
        country, served = roster
        homes = ['t', 'i', 'v']
        sample = country.sample().reset_index().set_index(homes)
        assert served.reset_index().set_index(homes).index.isin(sample.index).all()
        combined = Feature('plantings')(countries=['Ethiopia'])
        assert list(combined.index.names) == [
            'country', 't', 'v', 'i', 'plot_id', 'j', 'season', 'planting_obs']
        one = combined.xs('Ethiopia', level='country').reorder_levels(served.index.names)
        assert one.sort_index().equals(served.sort_index())
