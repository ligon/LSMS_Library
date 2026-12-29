"""Released sampling areas in Malawi (#1577, #1275).

Compare the two meanings of the 2024-25 cover field called strata. For
retained interviews, check the guide's EA join against the producer's
household link to IHS3. Report aggregate differences only.
"""

import pytest

import lsms_library as ll
from lsms_library.local_tools import format_id, get_dataframe
from lsms_library.paths import countries_root

pytestmark = pytest.mark.requires_s3
MALAWI = countries_root() / 'Malawi'
IHS3 = 'Full_Sample/Household/hh_mod_a_filt.dta'
CROSS_SECTION = 'Cross_Sectional/hh_mod_a_filt.dta'
PREFIX = {'2016-17': 'cs-17-', '2019-20': 'cs-19-', '2024-25': 'cs-24-'}
IHPS = 'Panel/hh_mod_a_filt_24.dta'


@pytest.fixture(scope='module')
def country():
    return ll.Country('Malawi')


@pytest.fixture(scope='module')
def sample(country):
    return country.sample()


@pytest.mark.parametrize('wave, source, field, n, categories, aliases', [
    ('2004-05', 'sec_a.dta', 'strata', 11_280, 30, {
        'Lilongwe,non-city': ('Lilongwe', 960),
        'Zomba, non-city': ('Zomba', 480),
        'Blantyre, non-city': ('Blantyre', 240),
    }),
    ('2010-11', IHS3, 'hh_a01', 12_271, 31, {
        'Nkhota kota': ('Nkhotakota', 384),
        'Blanytyre': ('Blantyre', 383),
        'Nkhatabay': ('Nkhata Bay', 382),
    }),
    ('2016-17', CROSS_SECTION, 'district', 12_447, 32, {
        'Zomba Non-City': ('Zomba', 384),
        'Nkhatabay': ('Nkhata Bay', 383),
    }),
    ('2019-20', CROSS_SECTION, 'district', 11_434, 32, {
        'Zomba Non-City': ('Zomba', 352),
        'Nkhatabay': ('Nkhata Bay', 336),
    }),
    ('2024-25', CROSS_SECTION, 'district', 12_888, 33, {
        'Zomba Non-City': ('Zomba', 384),
        'Nkhatabay': ('Nkhata Bay', 368),
    }),
])
def test_served_labels_against_the_source(sample, wave, source, field, n, categories, aliases):
    cover = get_dataframe(MALAWI / wave / 'Data' / source, columns=['case_id', field])
    rows = sample.xs(wave, level='t')
    ids = cover.case_id.map(format_id)
    if wave in PREFIX:
        rows = rows.loc[rows.SampleComponent.eq('IHS')]
        ids = PREFIX[wave] + ids
    assert len(rows) == len(cover) == n
    assert ids.is_unique and rows.index.is_unique and ids.isin(rows.index).all()
    labels = cover[field].astype('string')
    served = rows.loc[ids, 'strata'].reset_index(drop=True)
    assert labels.notna().all() and served.notna().all()
    assert labels.nunique() == served.nunique() == categories
    for original, (_, count) in aliases.items():
        assert labels.eq(original).sum() == count
    expected = labels.replace({k: v for k, (v, _) in aliases.items()})
    assert expected.eq(served).all()
    if field != 'strata':
        assert rows.strata.eq(rows.District).all()


def _codes(wave, source, columns):
    return get_dataframe(MALAWI / wave / 'Data' / source, columns=columns,
                         convert_categoricals=False, missing_codes=False)


def test_ihs6_strata_codes_and_the_separate_camp_frame():
    cover = _codes('2024-25', CROSS_SECTION, ['ea_id', 'district', 'strata', 'camp'])
    assert cover.notna().all().all()
    camp = cover.camp.eq(1)
    assert (camp.sum(), cover.loc[camp, 'ea_id'].nunique()) == (386, 24)
    assert cover.district.eq(401).eq(camp).all()
    assert cover.strata.eq('999').eq(camp).all()
    regular = cover.loc[~camp]
    assert (len(regular), regular.ea_id.nunique(), regular.district.nunique()) == (12_502, 782, 32)
    assert regular.district.map(format_id).eq(regular.strata).all()
    assert cover.groupby('ea_id').strata.nunique().eq(1).all()


def test_retained_panel_areas_match_the_ihs3_household_link(country, sample):
    panel = _codes('2024-25', IHPS, ['case_id', 'ea_id', 'y4_hhid', 'y5_hhid', 'region_orig',
                                     'reside_orig', 'strata', 'dist_to_IHS3location'])
    refresh = panel.y4_hhid.map(format_id).isna()
    assert refresh.sum() == 815
    assert panel.dist_to_IHS3location.isna().eq(refresh).all()
    assert panel.region_orig.isin([1, 2, 3]).all() and panel.reside_orig.isin([1, 2]).all()
    assert panel.strata.eq((panel.region_orig - 1) * 2 + panel.reside_orig).all()
    kept = panel.loc[~refresh].copy()
    kept['case_id'] = kept.case_id.map(format_id)
    assert (len(kept), kept.case_id.nunique(), kept.ea_id.nunique()) == (1_948, 708, 51)
    assert kept.ea_id.map(format_id).eq(kept.case_id.str[:8]).all()
    base = _codes('2010-11', IHS3, ['case_id', 'ea_id', 'hh_a01', 'reside'])
    base['case_id'] = base.case_id.map(format_id)
    linked = kept.merge(base, on='case_id', suffixes=('', '_2010'), validate='many_to_one')
    assert len(linked) == len(kept)
    assert linked.ea_id.map(format_id).eq(linked.ea_id_2010.map(format_id)).all()
    assert linked.hh_a01.nunique() == 27
    assert linked.hh_a01.floordiv(100).eq(linked.region_orig).all()
    assert linked.reside.eq(linked.reside_orig).all()
    assert linked.groupby('strata').ea_id.nunique().tolist() == [3, 3, 6, 15, 6, 18]

    # The public join can use v alone, after verifying one set of labels per area.
    area = ['Region', 'District', 'Rural']
    origin = sample.xs('2010-11', level='t')[['v', *area]].drop_duplicates()
    assert len(origin) == 768 and origin.v.is_unique
    current = sample.xs('2024-25', level='t')
    retained = current.loc[current.SampleComponent.eq('IHPS')]
    assert len(retained) == len(kept)
    walk = country.updated_ids['2024-25']
    ids = linked.y5_hhid.map(format_id).map(lambda i: walk.get(i, i))
    assert ids.is_unique and ids.isin(retained.index).all()
    assert retained.loc[ids, 'v'].reset_index(drop=True).eq(linked.ea_id.map(format_id)).all()
    paired = retained.join(origin.set_index('v'), on='v', rsuffix='_2010', validate='many_to_one')
    before = paired[[f'{c}_2010' for c in area]].set_axis(area, axis=1)
    assert before.notna().all().all() and paired[area].notna().all().all()
    changed = paired[area].ne(before)
    assert changed.sum().to_dict() == {'Region': 139, 'District': 455, 'Rural': 314}
    assert changed.any(axis=1).sum() == 532
