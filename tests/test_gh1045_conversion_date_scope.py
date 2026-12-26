"""Generated stock Niger Date builds through the automatic converter (#1045).

The two modern date specifications and their Country finalization are stock.
There are no survey files, DVC stage results or hand-stamped cache objects.
The optional 2014 date role is invented for the strict selection control.
"""
import json
import warnings
from pathlib import Path
import shutil

import lsms_library
import pandas as pd
import pytest
import yaml

from lsms_library import Country, conversion, datetime_parse, local_tools, paths

STOCK = Path(conversion.__file__).parent / 'countries/Niger'
WAVES = ('2011-12','2014-15','2018-19','2021-22')
OLD, MODERN, LAST = WAVES[1:]
MODERN_ID = 'E_901001'
LAST_ID = 'E_902002'
OLD_ID = '9030032'
SOURCE_NAMES = {'s00_me_ner2018.dta': MODERN, 's00_me_ner2021.dta': LAST,
                'invented-old-cover.dta': OLD, 'invented-unavailable-2018-date.dta': MODERN}
SAMPLE_IDS = dict(zip(WAVES, ['70010', OLD_ID, MODERN_ID, LAST_ID], strict=True))


def frame(*wave_ids, has_household=True):
    keys = [(SAMPLE_IDS[w], w) for w in wave_ids] if has_household else [(w,) for w in wave_ids]
    names = ['i','t'] if has_household else ['t']
    return pd.DataFrame({'Expenditure':[1000.] * len(keys)},
        index=pd.MultiIndex.from_tuples(keys, names=names))


def factor(yr, country='Niger'):
    rows = conversion._load_factors()
    (value,) = rows.loc[(rows['Country']==country) & (rows['_date']==pd.Timestamp(yr,1,1)), 'FX'].tolist()
    return value


def scaled(*years):
    return [1000./factor(y) for y in years]


def fx(data, **kw):
    return conversion.convert(data, 'FX', country='Niger', **kw)['Expenditure'].tolist()


def stamp(when):
    return pd.Timestamp(when)


def reference_map():
    return {'Niger': {(MODERN_ID, MODERN): stamp('2019-06-15 10:00:00'),
                      (LAST_ID, LAST): stamp('2022-06-15 10:00:00')}}


@pytest.fixture
def actor(tmp_path, monkeypatch):
    config = tmp_path/'countries'
    niger = config/'Niger'
    for wave in ('', *WAVES):
        dest = niger/wave/'_'
        dest.mkdir(parents=True)
        for src in (STOCK/wave/'_').iterdir():
            if src.is_file() and (src.suffix in ('.org','.yml','.py') or src.name=='Makefile'):
                shutil.copyfile(src, dest/src.name)
        if not wave:
            continue
        path = dest/'data_info.yml'
        spec = yaml.safe_load(path.read_text())
        # Only the older declaration is hypothetical. The two modern dates
        # use their exact stock definition, same formatter and same parser.
        spec['sample'] = {
            'file': f'invented-sample-{wave}.dta', 'idxvars': {'i': 'hhid'},
            'myvars': {n:n for n in ('v','weight','panel_weight','strata','Rural')},
        }
        if wave==OLD:
            spec['interview_date'] = {
                'file':'invented-old-cover.dta',
                'idxvars':{'i':['GRAPPE','MENAGE','EXTENSION']},
                'myvars':{f'int_{n}':{'datetime':n,'calendar':'gregorian',
                                     'format':'%Y-%m-%d','resolution':'day'}
                          for n in ('start','end')},
            }
        path.write_text(yaml.safe_dump(spec, sort_keys=False))
    # The stock 2021–22 sample needs a nonempty panel map (#2513).
    # Link a household outside these date extracts so the four tested
    # households keep their original IDs and remain unrelated.
    other = 'E_903003'
    assert other not in SAMPLE_IDS.values()
    links = {f'{LAST},{other}': f'{MODERN},{other}'}
    updates = {w: {} for w in WAVES}
    updates[LAST][other] = other
    (niger/'_/panel_ids.json').write_text(json.dumps(links))
    (niger/'_/updated_ids.json').write_text(json.dumps(updates))
    assert not any(config.rglob('*.dta'))
    source_calls = []
    condition = {'old': 'valid', 'modern': 'valid'}

    def source(path, **kwargs):
        file = Path(path).name
        if file.startswith('invented-sample-') and file.endswith('.dta'):
            w = file[len('invented-sample-'):-4]
            assert w in WAVES
            return pd.DataFrame(dict(hhid=[SAMPLE_IDS[w]],v=[f'invented-v-{w}'],
                          weight=[1.],panel_weight=[1.],strata=['invented'],Rural=['Rural']))
        assert file in SOURCE_NAMES, file  # never delegate to native or a cache
        source_calls.append(SOURCE_NAMES[file])
        if file=='invented-old-cover.dta':
            if condition['old']=='missing':
                raise FileNotFoundError('invented unavailable historical cover')
            start = '2014-02-30' if condition['old']=='invalid' else '2014-11-12'
            return pd.DataFrame(dict(GRAPPE=[903],MENAGE=[3],EXTENSION=[2],start=[start],end=['2014-11-13']))
        if SOURCE_NAMES[file] == MODERN and condition['modern'] == 'missing':
            raise FileNotFoundError('invented unavailable declared 2018-19 cover')
        yr = 2019 if file=='s00_me_ner2018.dta' else 2022
        grappe, menage = (901,1) if yr==2019 else (902,2)
        return pd.DataFrame(dict(grappe=[grappe], menage=[menage], s00q23a=[f'{yr}-06-15T10:00:00'],
             s00q23b=[f'{yr}-06-15T11:00:00'], s00q24a=[''],s00q24b=[''],s00q25a=[''],s00q25b=['']))

    monkeypatch.setenv('LSMS_COUNTRIES_ROOT', str(config))
    monkeypatch.setenv('LSMS_DATA_DIR', str(tmp_path/'data'))
    monkeypatch.delenv('LSMS_DATE_STRICT', raising=False)
    monkeypatch.setattr(local_tools,'get_dataframe',source)
    # Retain the stock object shared with the Country footer writer.
    datetime_parse._clear_datetime_reports()
    paths.countries_root.cache_clear()
    paths.data_root.cache_clear()
    conversion._interview_dates.cache_clear()
    try:
        model=Country('Niger',preload_panel_ids=False)
        assert model.file_path==niger and list(model.waves)==list(WAVES)
        assert 'interview_date' not in model[WAVES[0]].data_scheme
        yield condition, source_calls, niger
    finally:
        datetime_parse._clear_datetime_reports()
        conversion._interview_dates.cache_clear()
        paths.countries_root.cache_clear()
        paths.data_root.cache_clear()


def modern_is_valid(calls, wave=MODERN):
    sample = Country('Niger',preload_panel_ids=False).interview_date(waves=[wave])
    actual = sample.reset_index()
    assert actual['i'].tolist()==[SAMPLE_IDS[wave]] and actual['t'].tolist()==[wave]
    assert actual['visit'].tolist()==[1]
    start = actual['Interview start'].iloc[0]
    assert start==reference_map()['Niger'][(SAMPLE_IDS[wave], wave)]
    assert calls==[wave]
    return start


def current_declarations(niger):
    """No hypothetical history for the reproduced current conversion defect."""
    path = niger / OLD / '_' / 'data_info.yml'
    spec = yaml.safe_load(path.read_text())
    del spec['interview_date']
    path.write_text(yaml.safe_dump(spec, sort_keys=False))


@pytest.mark.parametrize('strict', [False, True], ids=['ordinary', 'strict'])
def test_unrequested_existing_date_source_does_not_replace_actual_factor(actor, monkeypatch, strict):
    condition, calls, niger = actor
    current_declarations(niger)
    condition['modern'] = 'missing'
    if strict:
        monkeypatch.setenv('LSMS_DATE_STRICT', '1')
    with warnings.catch_warnings():
        warnings.filterwarnings('error', message='.*falling back to wave-nominal dates')
        assert fx(frame(LAST)) == pytest.approx(scaled(2022))
    assert calls == [LAST]
    assert fx(frame(LAST), interview_dates=reference_map()) == pytest.approx(scaled(2022))
    assert fx(frame(LAST), interview_dates={}) == pytest.approx(scaled(2021))
    # A generic failure of an actually selected source keeps the existing
    # best-effort fallback for the full selected Date table, not a new policy.
    with pytest.warns(UserWarning, match='falling back to wave-nominal dates'):
        assert fx(frame(MODERN, LAST)) == pytest.approx(scaled(2018, 2021))
    assert MODERN in calls


@pytest.mark.parametrize('coverage', ['fresh-short', 'stale-wider'])
def test_country_date_miss_neither_rebuilds_nor_replaces_unselected_coverage(
        actor, tmp_path, monkeypatch, coverage):
    condition, calls, niger = actor
    current_declarations(niger)
    c = Country('Niger', preload_panel_ids=False)
    first = [MODERN] if coverage == 'fresh-short' else [MODERN, LAST]
    dates = c.interview_date(waves=first)
    assert set(dates.index.get_level_values('t')) == set(first)
    data = paths.data_root('Niger')
    incumbent = data / 'var' / 'interview_date.parquet'
    witness = incumbent.stat().st_ino, incumbent.read_bytes()
    before_key = local_tools.read_parquet_cache_hash(incumbent)
    assert set(local_tools.read_parquet_cache_waves(incumbent)) == set(first)
    assert before_key == c._table_cache_hash('interview_date', first)
    date_wave = data / MODERN / '_' / 'interview_date.parquet'
    assert date_wave.exists()
    # Model independent absence of this generated Wave cache, not a modified
    # or hand-stamped Country footer. A former union would have to decode the
    # unrequested source callback and fail.
    date_wave.rename(tmp_path / 'withheld-generated-2018-date.parquet')
    if coverage == 'stale-wider':
        # Valid but newly changed declaration defeats the previous full cache.
        # No real source or producer receipt is changed.
        info = niger / MODERN / '_' / 'data_info.yml'
        spec = yaml.safe_load(info.read_text())
        spec['interview_date']['file'] = 'invented-unavailable-2018-date.dta'
        info.write_text(yaml.safe_dump(spec, sort_keys=False))
        assert Country('Niger', preload_panel_ids=False)._table_cache_hash('interview_date', [LAST]) != before_key
    condition['modern'] = 'missing'
    calls.clear()
    monkeypatch.setattr(lsms_library, 'Country', lambda name, **kw: c)
    with warnings.catch_warnings():
        warnings.filterwarnings('error', message='.*falling back to wave-nominal dates')
        assert fx(frame(LAST)) == pytest.approx(scaled(2022))
    assert MODERN not in calls
    assert (incumbent.stat().st_ino, incumbent.read_bytes()) == witness
    assert set(local_tools.read_parquet_cache_waves(incumbent)) == set(first)
    if coverage == 'fresh-short':
        # The same actual Country instance is now an ordinary caller again.
        condition['modern'] = 'valid'
        calls.clear()
        successor = c.interview_date(waves=[LAST])
        assert successor['Interview start'].tolist() == [reference_map()['Niger'][(LAST_ID, LAST)]]
        assert MODERN in calls
        assert set(local_tools.read_parquet_cache_waves(incumbent)) == {MODERN, LAST}


def test_date_strict_warm_selects_reports_and_cold_selected_failures_remain_fatal(actor, monkeypatch):
    condition, calls, _ = actor
    condition['old'] = 'invalid'
    # The mixed request selects a bad date, so the ordinary call records
    # the finding and legitimately leaves its protective footer.
    with pytest.warns(datetime_parse.DatetimeParseWarning, match='Niger/interview_date/2014-15/int_start'):
        assert fx(frame(OLD, MODERN)) == pytest.approx(scaled(2014, 2019))
    assert OLD in calls
    calls.clear()
    monkeypatch.setenv('LSMS_DATE_STRICT', '1')
    assert fx(frame(MODERN)) == pytest.approx(scaled(2019))
    assert calls == []
    # No manual conversion memo clear: strictness must not borrow the
    # ordinary lookup's memoized answer for the identical selected set.
    with pytest.raises(datetime_parse.DatetimeParseError, match='Niger/interview_date/2014-15/int_start'):
        fx(frame(OLD, MODERN))
    assert calls == []
    assert fx(frame(OLD, MODERN), interview_dates=reference_map()) == pytest.approx(scaled(2014, 2019))


def test_selected_cold_strict_remains_fatal(actor, tmp_path, monkeypatch):
    condition, calls, _ = actor
    condition['old'] = 'invalid'
    c = Country('Niger', preload_panel_ids=False)
    c.interview_date(waves=[MODERN])
    data = paths.data_root('Niger')
    country_result = data / 'var' / 'interview_date.parquet'
    date_wave = data / MODERN / '_' / 'interview_date.parquet'
    date_wave.rename(tmp_path / 'withheld-generated-2018-date.parquet')
    monkeypatch.setattr(lsms_library, 'Country', lambda name, **kw: c)
    monkeypatch.setenv('LSMS_DATE_STRICT', '1')
    calls.clear()
    with pytest.raises(datetime_parse.DatetimeParseError, match='Niger/interview_date/2014-15/int_start'):
        fx(frame(OLD))
    assert OLD in calls
    assert set(local_tools.read_parquet_cache_waves(country_result)) == {MODERN}

    # A failed automatic lookup must not leave its private context on the
    # same instance. Direct ordinary Date should open and grow prior coverage.
    monkeypatch.delenv('LSMS_DATE_STRICT')
    calls.clear()
    recovered = c.interview_date(waves=[LAST])
    assert MODERN in calls and OLD not in calls
    assert recovered['Interview start'].tolist() == [reference_map()['Niger'][(LAST_ID, LAST)]]
    assert set(local_tools.read_parquet_cache_waves(country_result)) == {MODERN, LAST}


def test_valid_mixed_countries_lookup_uses_each_own_waves(actor, monkeypatch):
    _, calls, niger = actor
    current_declarations(niger)
    benin_calls = []

    class Benin:
        data_scheme = ['interview_date']
        waves = ['2018-19', '2021-22']

        def interview_date(self, *, waves=None):
            benin_calls.append(waves)
            dates = pd.DataFrame(
                {'Int_t': pd.to_datetime(['2019-06-15']),
                 't': [MODERN], 'i': [MODERN_ID]})
            return dates.set_index(['i', 't'])

    def country_factory(country, **kwargs):
        return Benin() if country == 'Benin' else Country(country, **kwargs)

    monkeypatch.setattr(lsms_library, 'Country', country_factory)
    idx = pd.MultiIndex.from_tuples(
        [('Niger', LAST_ID, LAST), ('Benin', MODERN_ID, MODERN),
         ('Niger', MODERN_ID, MODERN), ('Niger', 'unknown-wave', '2018-unknown')],
        names=['country', 'i', 't'])
    pooled = pd.DataFrame({'Expenditure': [1000.] * len(idx)}, index=idx)
    result = conversion.convert(pooled, 'FX')
    assert result.index.equals(pooled.index)
    assert result['Expenditure'].tolist() == pytest.approx(
        [scaled(2022)[0], 1000. / factor(2019, 'Benin'), *scaled(2019, 2018)])
    assert set(calls) == {MODERN, LAST}
    assert benin_calls == [[MODERN]]


def test_no_household_or_no_date_uses_nominal_without_unrelated_query(actor, monkeypatch):
    _, calls, _ = actor
    factory_calls = []

    class NoDate:
        data_scheme = []

    def country_factory(country, **kwargs):
        factory_calls.append(country)
        return NoDate()

    monkeypatch.setattr(lsms_library, 'Country', country_factory)
    assert fx(frame(LAST, has_household=False)) == pytest.approx(scaled(2021))
    null_household = pd.DataFrame({'Expenditure': [1000.]}, index=pd.MultiIndex.from_tuples(
        [(None, LAST)], names=['i', 't']))
    assert fx(null_household) == pytest.approx(scaled(2021))
    assert factory_calls == []
    assert fx(frame(LAST)) == pytest.approx(scaled(2021))
    assert factory_calls == ['Niger'] and calls == []


def test_first_disjoint_date_miss_warns_without_triggering_nominal_fallback(actor, monkeypatch):
    import lsms_library.country as country_mod

    monkeypatch.setattr(country_mod, '_REBUILD_HISTORY', {})
    _, calls, niger = actor
    current_declarations(niger)
    c = Country('Niger', preload_panel_ids=False)
    assert len(c.interview_date(waves=[MODERN])) == 1
    target = paths.data_root('Niger') / 'var' / 'interview_date.parquet'
    before = target.stat().st_ino, target.read_bytes()
    assert local_tools.read_parquet_cache_waves(target) == [MODERN]
    calls.clear()

    with warnings.catch_warnings(record=True) as logged:
        warnings.simplefilter('always')
        warnings.filterwarnings('error', category=country_mod.CacheRebuildWarning,
                                message=r'^Niger/interview_date is being rebuilt from source AGAIN')
        first = fx(frame(LAST))
        memoized = fx(frame(LAST))

    assert first == memoized == pytest.approx(scaled(2022))
    assert calls == [LAST]
    rebuilt, = [w.message for w in logged
                if isinstance(w.message, country_mod.CacheRebuildWarning)
                and w.message.table == 'interview_date']
    assert rebuilt.reason.startswith('coverage:') and rebuilt.waves == (LAST,)
    assert not any('falling back to wave-nominal dates' in str(w.message) for w in logged)
    assert (target.stat().st_ino, target.read_bytes()) == before
    assert local_tools.read_parquet_cache_waves(target) == [MODERN]


def test_actual_repeat_of_a_failed_selected_date_scope_still_warns(actor, monkeypatch):
    import lsms_library.country as country_mod

    monkeypatch.setattr(country_mod, '_REBUILD_HISTORY', {})
    condition, calls, niger = actor
    current_declarations(niger)
    c = Country('Niger', preload_panel_ids=False)
    assert len(c.interview_date(waves=[LAST])) == 1
    target = paths.data_root('Niger') / 'var' / 'interview_date.parquet'
    before = target.stat().st_ino, target.read_bytes()
    calls.clear()
    condition['modern'] = 'missing'

    def query():
        with warnings.catch_warnings(record=True) as logged:
            warnings.simplefilter('always')
            assert fx(frame(MODERN)) == pytest.approx(scaled(2018))
        assert any('falling back to wave-nominal dates' in str(w.message) for w in logged)
        rebuilt, = [w.message for w in logged
                    if isinstance(w.message, country_mod.CacheRebuildWarning)
                    and w.message.table == 'interview_date']
        assert rebuilt.waves == (MODERN,)
        return rebuilt.reason

    assert query().startswith('coverage:')
    assert calls and set(calls) == {MODERN}
    calls.clear()
    # Force only the lookup to try its genuine failed producer again.
    conversion._interview_dates.cache_clear()
    assert query().startswith('repeat: coverage:')
    assert calls and set(calls) == {MODERN}
    assert (target.stat().st_ino, target.read_bytes()) == before
    assert local_tools.read_parquet_cache_waves(target) == [LAST]


def test_successful_nonpublishing_auxiliary_date_can_be_retried(actor, monkeypatch):
    import lsms_library.country as country_mod

    monkeypatch.setattr(country_mod, '_REBUILD_HISTORY', {})
    _, calls, niger = actor
    current_declarations(niger)
    c = Country('Niger', preload_panel_ids=False)
    assert len(c.interview_date(waves=[MODERN])) == 1
    target = paths.data_root('Niger') / 'var' / 'interview_date.parquet'
    before = target.stat().st_ino, target.read_bytes()
    calls.clear()

    def query():
        with warnings.catch_warnings(record=True) as logged:
            warnings.simplefilter('always')
            warnings.filterwarnings('error', category=country_mod.CacheRebuildWarning,
                                    message=r'^Niger/interview_date is being rebuilt from source AGAIN')
            result = fx(frame(LAST))
        assert result == pytest.approx(scaled(2022))
        rebuild, = [w.message for w in logged
                    if isinstance(w.message, country_mod.CacheRebuildWarning)
                    and w.message.table == 'interview_date']
        assert rebuild.reason.startswith('coverage:') and rebuild.waves == (LAST,)
        assert not any('falling back to wave-nominal dates' in str(w.message) for w in logged)

    query()
    assert calls == [LAST]
    # A distinct strict memo partition makes a new Country coverage miss,
    # but the first lookup intentionally preserved the unrelated incumbent.
    monkeypatch.setenv('LSMS_DATE_STRICT', '1')
    query()
    assert calls == [LAST]  # the second, healthy build reused the actual Wave cache
    assert (target.stat().st_ino, target.read_bytes()) == before
    assert local_tools.read_parquet_cache_waves(target) == [MODERN]
