"""The IHPS 2016 cover labels 210 differently from its own codebook.

The 2016 panel BID (p. 34) and the linked IHS3 cover distinguish 210
(Lilongwe City) from 206 (Lilongwe Non-City). Check the released codes
independently of the alias shared by sample and cluster_features.
"""
import pytest

import lsms_library as ll
from lsms_library.local_tools import format_id, get_dataframe

PANEL = '2016-17'
BASE = '2010-11'
IHS3 = 'Full_Sample/Household/hh_mod_a_filt.dta'
IHPS = 'Panel/hh_mod_a_filt_16.dta'


def test_district_mapping_reserves_the_panel_city_spelling_for_the_city():
    table = ll.Country('Malawi').categorical_mapping['district']
    lookup = table.set_index('Alternate Spelling', verify_integrity=True)['Preferred Label']
    assert lookup['Lilongewe'] == 'Lilongwe City'
    assert lookup['Lilonge Non-City'] == 'Lilongwe'
    assert lookup['Lilongwe,non-city'] == 'Lilongwe'
    assert lookup['Lilongwe/Lilongwe City'] == 'Lilongwe'


@pytest.mark.requires_s3
def test_alias_is_specific_to_code_210_on_the_2016_panel_cover():
    import pyreadstat
    from lsms_library.data_access import get_data_file

    covers = [('2004-05', 'sec_a.dta', 'dist'), ('2004-05', 'sec_a.dta', 'strata'),
              (BASE, IHS3, 'hh_a01'), ('2013-14', 'HH_MOD_A_FILT_13.dta', 'district')]
    for wave, year in [(PANEL, '16'), ('2019-20', '19'), ('2024-25', '24')]:
        covers.append((wave, 'Cross_Sectional/hh_mod_a_filt.dta', 'district'))
        covers.append((wave, f'Panel/hh_mod_a_filt_{year}.dta', 'district'))
    matches = []
    for wave, file, field in covers:
        source = get_data_file(f'Malawi/{wave}/Data/{file}')
        _, meta = pyreadstat.read_dta(str(source), metadataonly=True)
        labels = meta.variable_value_labels[field]
        matches.extend((wave, file, field, code) for code, text in labels.items() if text == 'Lilongewe')
        if file == IHPS:
            assert labels[206] == 'Lilonge Non-City'
        elif wave != '2004-05':
            assert (labels[206], labels[210]) == ('Lilongwe', 'Lilongwe City')
    assert matches == [(PANEL, IHPS, 'district', 210)]


@pytest.mark.requires_s3
def test_ihps_uses_the_codebook_district_in_both_public_tables():
    country = ll.Country('Malawi')
    raw = get_dataframe(country[PANEL].file_path / 'Data' / IHPS,
                        columns=['case_id', 'y3_hhid', 'ea_id', 'district'],
                        convert_categoricals=False, missing_codes=False)
    original = get_dataframe(country[BASE].file_path / 'Data' / IHS3,
                             columns=['case_id', 'ea_id', 'hh_a01'],
                             convert_categoricals=False, missing_codes=False)
    duplicates = original.case_id.duplicated().sum()
    assert duplicates == 0
    linked = original.set_index('case_id').reindex(raw.case_id)
    districts = raw.district.nunique()
    assert len(raw) == 2508 and districts == 29
    # Keep any comparison failure free of household and cluster identifiers.
    district_matches = (raw.district.to_numpy() == linked.hh_a01.to_numpy()).sum()
    ea_matches = (raw.ea_id.map(format_id).to_numpy() == linked.ea_id.map(format_id).to_numpy()).sum()
    assert district_matches == ea_matches == 2508

    sample = country.sample(waves=[PANEL]).droplevel('t')
    clusters = country.cluster_features(waves=[PANEL]).droplevel('t')
    assert len(sample) == 14955 and len(clusters) == 881
    unique_keys = sample.index.is_unique and clusters.index.is_unique
    assert unique_keys
    rename = country.updated_ids[PANEL]
    households = raw.y3_hhid.map(format_id).map(lambda i: rename.get(i, i))
    unique_households = households.nunique()
    assert unique_households == 2508
    panel = sample.loc[sample.SampleComponent.eq('IHPS')]
    assert len(panel) == 2508
    panel = panel.reindex(households)
    missing = panel[['District', 'strata']].isna().sum().sum()
    assert missing == 0
    district_count = panel.District.nunique()
    strata_count = panel.strata.nunique()
    assert district_count == 29 and strata_count == 6
    correct_eas = (panel.v.to_numpy() == raw.ea_id.map(format_id).to_numpy()).sum()
    assert correct_eas == 2508
    by_ea = clusters.reindex(panel.v)
    paired = (panel.District.to_numpy() == by_ea.District.to_numpy()).sum()
    assert paired == 2508
    for code, label, n, eas in [(210, 'Lilongwe City', 317, 12), (206, 'Lilongwe', 265, 9)]:
        selected = panel.loc[raw.district.eq(code).to_numpy()]
        counts = (len(selected), selected.v.nunique(), sample.v.isin(selected.v).sum(),
                  selected.District.eq(label).sum())
        assert counts == (n, eas, n, n)
        if code == 210:
            urban = selected.strata.eq('Center - Urban').sum()
            assert urban == n
    city_counts = (sample.District.eq('Lilongwe City').sum(), clusters.District.eq('Lilongwe City').sum())
    assert city_counts == (893, 48)


@pytest.mark.requires_s3
def test_earlier_strata_keep_their_own_spellings_and_membership():
    country = ll.Country('Malawi')
    for wave, file, field, changed, groups in [
        ('2004-05', 'sec_a.dta', 'strata', 1680, 30),
        (BASE, IHS3, 'hh_a01', 1149, 31),
    ]:
        raw = get_dataframe(country[wave].file_path / 'Data' / file, columns=['case_id', field])
        labels = raw.set_index(raw.case_id.map(format_id))[field].astype('string').sort_index()
        served = country.sample(waves=[wave]).droplevel('t').sort_index()
        same_keys = labels.index.equals(served.index)
        assert same_keys
        missing = labels.isna().sum() + served.strata.isna().sum()
        assert missing == 0
        counts = (labels.nunique(), served.strata.nunique())
        assert counts == (groups, groups)
        different = labels.ne(served.strata)
        differences = different.sum()
        assert differences == changed
        if wave == '2004-05':
            label_counts = labels[different].value_counts().to_dict()
            assert label_counts == {
                'Lilongwe,non-city': 960, 'Zomba, non-city': 480, 'Blantyre, non-city': 240}
            expected = labels.replace({'Lilongwe,non-city': 'Lilongwe', 'Zomba, non-city': 'Zomba',
                                       'Blantyre, non-city': 'Blantyre'})
            city = labels.eq('Lilongwe City')
            combined = city | labels.eq('Lilongwe,non-city')
            totals = (city.sum(), combined.sum(), served.District[combined].eq('Lilongwe').sum())
            assert totals == (480, 1440, 1440)
        else:
            expected = served.District
        matches = served.strata.eq(expected).sum()
        assert matches == len(served)
