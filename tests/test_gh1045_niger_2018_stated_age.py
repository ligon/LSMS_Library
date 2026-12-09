"""Generated stock Niger 2018 Wave guards for the local stated-age conversion."""
from collections import Counter
from pathlib import Path

import pandas as pd
import pytest

from lsms_library import Country, datetime_parse, local_tools
from lsms_library.paths import data_root


@pytest.fixture
def roster_sources(monkeypatch, tmp_path):
    monkeypatch.setenv('LSMS_DATA_DIR', str(tmp_path))
    monkeypatch.delenv('LSMS_DATE_STRICT', raising=False)
    monkeypatch.delenv('LSMS_NO_CACHE', raising=False)
    monkeypatch.setattr(datetime_parse, '_DATETIME_LEDGER', {})
    data_root.cache_clear()
    ids = list(range(1, 10))
    cover = pd.DataFrame({
        'grappe': [9] * len(ids), 'menage': ids,
        's00q23a': ['2018-11-15T09:10:11'] * 6 + ['##N/A##', '', '2018-11-15T09:10:11'],
    })
    people = pd.DataFrame({
        'grappe': [9] * len(ids), 'menage': ids, 's01q00a': ids,
        's01q01': ['Homme'] * len(ids), 's01q02': ['Chef de ménage'] * len(ids),
        's01q04a': [float('inf'), float('-inf'), '1e999', 9999, 50, 0, float('inf'),
                    float('-inf'), None],
        's01q03a': [15] * 8 + [None], 's01q03b': ['Décembre'] * 8 + [None],
        's01q03c': [2012] * 8 + [None], 's01q12': ['Oui'] * len(ids),
    })
    files = {'s01_me_ner2018.dta': people, 's00_me_ner2018.dta': cover}
    reads = Counter()

    def invented(path, *args, **kwargs):
        name = Path(path).name
        assert name in files, name
        reads[name] += 1
        return files[name].copy(deep=True)

    def forbid(*args, **kwargs):
        pytest.fail('unexpected acquisition of a generated source')

    monkeypatch.setattr(local_tools, 'get_dataframe', invented)
    monkeypatch.setattr(local_tools, '_ensure_dvc_pulled', forbid)
    yield files, reads
    data_root.cache_clear()


@pytest.mark.parametrize('strict', [False, True], ids=['declared-sentinel', 'strict-natural-blank'])
def test_niger_2018_nonfinite_stated_age_retains_own_clock_and_fallback(
    roster_sources, monkeypatch, strict,
):
    files, reads = roster_sources
    if strict:
        monkeypatch.setenv('LSMS_DATE_STRICT', '1')
        # Strict Date treats the declared sentinel as a reported defect, but
        # a natural blank is still a valid fallback input.
        files['s00_me_ner2018.dta'].loc[6, 's00q23a'] = ''
    counts = (7, 0, 2, 0) if strict else (7, 1, 1, 0)
    wave = Country('Niger', preload_panel_ids=False)['2018-19']
    result = wave.grab_data('household_roster')
    assert reads == Counter({name: 1 for name in files})
    assert result.index.is_unique
    assert 'interview_date' not in result
    assert list(result.index.get_level_values('pid')) == list(map(str, range(1, 10)))
    assert result['Age'].iloc[:8].tolist() == [5.92, 5.92, 5.92, 5.92, 50.0, 0.0, 6.0, 6.0]
    assert pd.isna(result['Age'].iloc[8])
    report, = datetime_parse.datetime_reports('Niger', 'household_roster')
    assert report['column'] == 'interview_date'
    assert (report['parsed'], report['sentinel'], report['missing'], report['unparsed']) == counts
    datetime_parse._DATETIME_LEDGER.clear()
    warm = Country('Niger', preload_panel_ids=False)['2018-19'].grab_data('household_roster')
    pd.testing.assert_frame_equal(result, warm, check_exact=True)
    assert reads == Counter({name: 1 for name in files})
    warm_report, = datetime_parse.datetime_reports('Niger', 'household_roster')
    assert warm_report['from_cache']
    assert (warm_report['parsed'], warm_report['sentinel'], warm_report['missing'],
            warm_report['unparsed']) == counts


@pytest.mark.parametrize('clock', ['15/11/2018', '##N/A##'])
def test_niger_2018_nonfinite_stated_age_does_not_mask_strict_clock_failure(
    roster_sources, monkeypatch, clock,
):
    files, _ = roster_sources
    monkeypatch.setenv('LSMS_DATE_STRICT', '1')
    files['s00_me_ner2018.dta'].loc[[0, 6], 's00q23a'] = [clock, '']
    wave = Country('Niger', preload_panel_ids=False)['2018-19']
    with pytest.raises(datetime_parse.DatetimeParseError):
        wave.grab_data('household_roster')
    assert not list(data_root().rglob('household_roster.parquet'))
