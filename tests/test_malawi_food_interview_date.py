"""Malawi's recorded date of the food module, beside the visit dates (GH #2234)."""
import pandas as pd
import pytest

from lsms_library import Country, datetime_parse, local_tools as lt

TABLE = 'interview_date'
FOOD = 'FoodInterviewDate'
META = {'2016-17': 'Cross_Sectional/hh_metadata.dta',
        '2019-20': 'Cross_Sectional/HH_MOD_META.dta',
        '2024-25': 'Cross_Sectional/hh_mod_meta.dta'}
COVER = 'Cross_Sectional/hh_mod_a_filt.dta'
PANEL = {'2016-17': ('Panel/hh_mod_a_filt_16.dta', 'y3_hhid'),
         '2019-20': ('Panel/hh_mod_a_filt_19.dta', 'y4_hhid')}


@pytest.fixture
def build(monkeypatch, tmp_path):
    monkeypatch.setenv('LSMS_DATA_DIR', str(tmp_path))
    monkeypatch.delenv('LSMS_NO_CACHE', raising=False)
    monkeypatch.delenv('LSMS_DATE_STRICT', raising=False)
    monkeypatch.setattr(datetime_parse, '_DATETIME_LEDGER', {})

    def run(wave, providers):
        def get(path, **kwargs):
            for key, frame in providers.items():
                if str(path).endswith(key):
                    if isinstance(frame, Exception):
                        raise frame
                    return frame.copy(deep=True)
            raise AssertionError(path)

        monkeypatch.setattr(lt, 'get_dataframe', get)
        return Country('Malawi', preload_panel_ids=False)[wave].grab_data(TABLE)

    return run


def split_wave(wave, blank):
    """Three cross-section households, one without a food row, and four panel ones."""
    y = wave[:4]
    name, key = PANEL[wave]
    return {
        COVER: pd.DataFrame({'case_id': ['c1', 'c2', 'no food row'],
                             'interviewDate': [f'{y}-08-13', f'{y}-08-20', f'{y}-08-27']}),
        name: pd.DataFrame({
            key: ['neither', 'second', 'blank', 'undated'],
            'interviewdate_v1': [f'{y}-06-01', '', f'{y}-06-03', ''],
            'interviewdate_v2': [f'{y}-09-01', f'{y}-09-02', '', ''],
            'consumption_date': [f'{y}-06-02', f'{y}-09-02', blank, f'{y}-07-07']}),
        META[wave]: pd.DataFrame({'case_id': ['c2', 'c1', 'not on the cover'],
                                  'moduleG_start_date': [f'{y}-08-21', '', f'{y}-08-22']}),
    }


@pytest.mark.parametrize('wave,blank,cs', [('2016-17', '##N/A##', 'cs-17-'), ('2019-20', '', 'cs-19-')])
def test_one_household_date_repeats_on_the_recorded_visits_only(build, wave, blank, cs):
    y = wave[:4]
    got = build(wave, split_wave(wave, blank)).droplevel('t')
    assert str(got[FOOD].dtype) == 'datetime64[us]'
    want = {('neither', 1): f'{y}-06-02', ('neither', 2): f'{y}-06-02',   # equals no visit
            ('second', 2): f'{y}-09-02', ('blank', 1): None,
            (cs + 'c1', 1): None, (cs + 'c2', 1): f'{y}-08-21',
            (cs + 'no food row', 1): None}   # its visit is served all the same
    # 'undated' has a food date and no visit date: no visit is invented for it.
    assert got.index.is_unique and set(got.index) == set(want)
    assert {k: (None if pd.isna(v) else str(v.date())) for k, v in got[FOOD].items()} == want
    assert got.loc[('neither', 1), 'Int_t'] == pd.Timestamp(f'{y}-06-01')
    report = {r['column']: r for r in datetime_parse.datetime_reports('Malawi', TABLE)}[FOOD]
    assert (report['n'], report['parsed'], report['missing'] + report['sentinel']) == (7, 4, 3)


def test_the_visits_survive_an_unavailable_food_source(build):
    providers = split_wave('2019-20', '')
    providers[META['2019-20']] = FileNotFoundError('not held')
    with pytest.warns(UserWarning, match='food_module'):
        got = build('2019-20', providers)
    assert FOOD not in got and len(got) == 7


def modern(food='2024-03-03T23:59:59'):
    return {
        COVER: pd.DataFrame({'case_id': ['11', '12', '13'],
                             'interviewDate': ['2024-02-29', '2024-07-11', '2024-07-12']}),
        'Panel/hh_mod_a_filt_24.dta': pd.DataFrame({
            'case_id': ['11', '118'], 'y5_hhid': ['refresh', 'retained'], 'y4_hhid': ['', 'old'],
            'interviewDate': ['2024-02-29', '2024-08-15'],
            'consumption_date': [food, '2024-08-18T07:00:00']}),
        # 13 has no food row, and 99 no cover row.
        META['2024-25']: pd.DataFrame({
            'case_id': ['11', '12', '99'],
            'moduleG_start_date': ['2024-03-03T23:59:59', '##N/A##', '2024-07-13T08:00:00']}),
    }


@pytest.fixture
def no_release_digest(monkeypatch):
    # The invented covers are not the release behind the sidecar that keys the refresh map.
    original = lt.cached_file_hash
    monkeypatch.setattr(lt, 'cached_file_hash', lambda path: None if str(path).endswith(
        'hh_mod_a_filt_24.dta.dvc') else original(path))


def test_2024_serves_the_day_once_per_interview(build, no_release_digest):
    got = build('2024-25', modern()).droplevel(['t', 'visit'])[FOOD]
    assert got.dropna().to_dict() == {'cs-24-11': pd.Timestamp('2024-03-03'),
                                      'retained': pd.Timestamp('2024-08-18')}
    assert got.index.tolist() == ['cs-24-11', 'cs-24-12', 'cs-24-13', 'retained']
    report = {r['column']: r for r in datetime_parse.datetime_reports('Malawi', TABLE)}[FOOD]
    assert report['n'] == 4      # the food row without a cover row is not read as a household


def test_2024_refuses_a_refresh_copy_with_another_food_date(build, no_release_digest):
    with pytest.raises(ValueError, match='refresh food dates disagree'):
        build('2024-25', modern(food='2024-03-04T08:00:00'))


YEAR = 'Malawi::interview_date::food-date-year-from-cover'
PADDED = '::interview_date::date-day-imputed'


def y13(file_year=2013, second_year=2013, first_year=2013):
    """2013-14 records the food module's day and month, and no year."""
    return {
        'HH_MOD_A_FILT_13.dta': pd.DataFrame({
            'y2_hhid': ['late', 'padded', 'half', 'odd', 'none', 'no food row'],
            'hh_a23a_1': [None, None, 3, 4, 5, 6],
            'hh_a23a_2': [None, 'MAY', 'MAY', 'MAY', 'MAY', 'MAY'],
            'hh_a23a_3': [None, first_year, 2013, 2013, 2013, 2013],
            'hh_a37a_1': [4, 9, None, None, None, None],
            'hh_a37a_2': ['AUGUST', 'AUGUST', None, None, None, None],
            'hh_a37a_3': [2013, second_year, None, None, None, None]}),
        'HH_META_13.dta': pd.DataFrame({
            'y2_hhid': ['late', 'padded', 'half', 'odd', 'none', 'not on the cover'],
            'hh_g_start_day': [4., 10., 1., 8., None, 2.],
            'hh_g_start_month': [8., 5., None, 57., 6., 6.],
            'hh_g_start': ['09/01/14 10:00:00'] * 6}),
        'Consumption Aggregate.dta': pd.DataFrame({
            'y2_hhid': ['late', 'padded', 'half', 'odd', 'none'], 'intyear': [file_year] * 5}),
    }


def test_2013_takes_the_covers_year_and_says_so_on_each_row(build):
    got = build('2013-14', y13()).droplevel('t')
    assert got[FOOD].dropna().to_dict() == {
        ('late', 2): pd.Timestamp('2013-08-04'),                       # only Visit 2 has a year
        ('padded', 1): pd.Timestamp('2013-05-10'), ('padded', 2): pd.Timestamp('2013-05-10')}
    # A blank month, an impossible one and a blank day are missing, never padded.
    assert got['Derivation'].fillna('').to_dict() == {
        ('late', 2): YEAR, ('padded', 1): f'{PADDED}+{YEAR}', ('padded', 2): YEAR,
        ('half', 1): '', ('odd', 1): '', ('none', 1): '',
        ('no food row', 1): ''}
    report = {r['column']: r for r in datetime_parse.datetime_reports('Malawi', TABLE)}[FOOD]
    assert report['n'] == 6      # the food row without a cover row is not read as a household


@pytest.mark.parametrize('years', [{'file_year': 2014}, {'second_year': 2014}, {'first_year': 2014}])
def test_2013_stops_where_the_years_disagree(build, years):
    with pytest.raises(ValueError, match='differs from the cover year'):
        build('2013-14', y13(**years))


def test_2013_serves_no_food_date_when_its_year_cannot_be_checked(build):
    providers = y13()
    providers['Consumption Aggregate.dta'] = FileNotFoundError('not held')
    with pytest.warns(UserWarning, match='consumption_file'):
        got = build('2013-14', providers)
    assert FOOD not in got and len(got) == 7


def test_2013_inputs_refuse_another_wave():
    with pytest.raises(ValueError, match='registered for 2013-14'):
        Country('Malawi', preload_panel_ids=False).derivation_inputs(YEAR, wave='2016-17')


NAMED = 'Malawi::interview_date::food-date-of-named-visit'


def y10(g1=(1., 1., 2., 2., None), g2=(1, 1, 2, 2, None), g3=(1, 1, 2, 2, None)):
    """2010-11's food files name a visit, item by item; the cover dates it."""
    ids = ['one visit', 'first', 'second', 'undated', 'blank']
    food = {f'hh_mod_{name}.dta': pd.DataFrame({'case_id': (ids + ['not on the cover']) * 2,
                                                'visit': [*visits, 2] * 2})
            for name, visits in (('g1', g1), ('g2', g2), ('g3', g3))}
    return {**food, 'hh_mod_a_filt.dta': pd.DataFrame({
        'case_id': ids + ['no food row'],
        'hh_a23_1': pd.to_datetime(['2010-08-31'] * 6),
        'hh_a23_2': pd.to_datetime([None, '2010-12-03', '2010-12-04', None, '2010-12-05', None])})}


def test_2010_takes_the_date_of_the_visit_the_food_file_names(build):
    got = build('2010-11', y10()).droplevel('t')
    first, second = pd.Timestamp('2010-08-31'), pd.Timestamp('2010-12-04')
    # No date where the named visit has none, nor where no visit is named.
    assert got[FOOD].dropna().to_dict() == {
        ('one visit', 1): first, ('first', 1): first, ('first', 2): first,
        ('second', 1): second, ('second', 2): second}
    assert got.index.is_unique and set(got.index) == {
        *[(i, 1) for i in y10()['hh_mod_a_filt.dta']['case_id']],
        ('first', 2), ('second', 2), ('blank', 2)}
    assert got['Derivation'].eq(NAMED).equals(got[FOOD].notna())
    assert got.loc[('second', 1), 'Int_t'] == first


@pytest.mark.parametrize('changed,match', [
    ({'g1': (1, 1, 3, 2, None), 'g2': (1, 1, 3, 2, None), 'g3': (1, 1, 3, 2, None)}, 'other than 1 or 2'),
    ({'g2': (1, 1, 1, 2, None)}, r'two visits for 1 household'),
    ({'g3': (1, 2, 2, 2, None)}, r'two visits for 1 household')])
def test_2010_stops_at_another_code_or_a_disagreement(build, changed, match):
    with pytest.raises(ValueError, match=match):
        build('2010-11', y10(**changed))


def test_2010_stops_when_a_food_file_cannot_be_read(build):
    # Served without its dates, the wave would be cached as if it had none.
    providers = y10()
    providers['hh_mod_g2.dta'] = FileNotFoundError('not held')
    with pytest.raises(FileNotFoundError):
        build('2010-11', providers)


def test_2010_food_files_are_among_the_waves_declared_sources():
    import yaml
    from lsms_library.countries.Malawi._ import _malawi_interview_dates as dates
    from lsms_library.paths import countries_root
    info = yaml.safe_load((countries_root() / 'Malawi/2010-11/_/data_info.yml').read_text())
    declared = set(lt._collect_file_paths_from_block(info[TABLE]))
    assert {f'Full_Sample/Household/{name}' for name in dates._FOOD_FILES_2010} < declared


@pytest.fixture(scope='module')
def served():
    from lsms_library.data_access import get_data_file
    try:
        held = get_data_file('Malawi/2019-20/Data/Panel/hh_mod_a_filt_19.dta')
    except Exception:  # noqa: BLE001 -- no microdata on this machine
        held = None
    if held is None:
        pytest.skip('Malawi microdata not available')
    return Country('Malawi').interview_date()


def _against_visits(frame):
    """Per household: food date recorded, equal to a visit, days to the nearest visit."""
    gap = (frame[FOOD] - frame['Int_t']).abs().dt.days
    by = gap.groupby([frame.index.get_level_values('i')]).min()
    return {'households': len(by), 'dated': int(by.notna().sum()), 'equal': int(by.eq(0).sum()),
            'over_30': int(by.gt(30).sum())}


@pytest.mark.requires_s3
@pytest.mark.parametrize('wave,want', [
    ('2010-11', {'households': 12271, 'dated': 12271, 'equal': 12271, 'over_30': 0}),
    ('2013-14', {'households': 4000, 'dated': 3997, 'equal': 3844, 'over_30': 26}),
    ('2016-17', {'households': 14955, 'dated': 14953, 'equal': 14552, 'over_30': 4}),
    ('2019-20', {'households': 14612, 'dated': 14612, 'equal': 13562, 'over_30': 11}),
    ('2024-25', {'households': 14835, 'dated': 14829, 'equal': 13385, 'over_30': 4}),
])
def test_delivered_counts(served, wave, want):
    assert _against_visits(served.xs(wave, level='t')) == want


@pytest.mark.requires_s3
def test_the_wave_without_a_food_date_is_missing(served):
    t = served.index.get_level_values('t')
    assert served.loc[t == '2004-05', FOOD].isna().all()
    first = served.groupby(level=['t', 'i'])[FOOD]
    assert (first.nunique() <= 1).all()          # one date per household
    assert (first.count().isin([0]) | first.count().eq(first.size())).all()


@pytest.mark.requires_s3
def test_the_2013_year_is_registered_and_its_inputs_join(served):
    keyed = served[served['Derivation'].fillna('').str.contains(YEAR, regex=False)]
    assert set(keyed.index.get_level_values('t')) == {'2013-14'}
    assert keyed[FOOD].notna().all() and served.xs('2013-14', level='t')[FOOD].notna().sum() == len(keyed)
    raw = Country('Malawi').derivation_inputs(YEAR)
    ids = pd.MultiIndex.from_frame(keyed.reset_index()[raw.index.names]).unique()
    assert ids.isin(raw.index).all()
    assert raw['intyear'].eq(2013).all()


@pytest.mark.requires_s3
def test_2010_dates_the_named_visit_and_its_inputs_give_the_date_back(served):
    from lsms_library.derivations import resolve_callable
    wave = served.xs('2010-11', level='t', drop_level=False)
    assert wave['Derivation'].eq(NAMED).all()
    raw = Country('Malawi').derivation_inputs(NAMED)
    assert raw['visit'].value_counts().to_dict() == {1: 10656, 2: 1615}
    derive = resolve_callable('lsms_library.countries.Malawi._._malawi_interview_dates:derive_food_visit_date')
    again = derive(raw['visit'], raw['hh_a23_1'], raw['hh_a23_2'])
    one = wave.groupby(level=['t', 'i'])[FOOD].first()
    assert again.reindex(one.index).eq(one).all()
    second = raw['visit'].eq(2)
    assert (raw['hh_a23_2'] - raw['hh_a23_1']).dt.days[second].median() == 104
