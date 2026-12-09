"""JSON crosswalks which parse but cannot safely identify households."""
import pytest

from tests.test_gh1590_wave_failure_manifest import survey


@pytest.mark.parametrize('warm', [False, True])
@pytest.mark.parametrize('file_name,payload,reason', [
    ('panel_ids.json', '[]', 'expected a JSON object'),
    ('updated_ids.json', 'null', 'expected a JSON object'),
    ('updated_ids.json', '{"2000": null}', 'wave mapping must be a JSON object'),
    ('updated_ids.json', '{"2000": {"synthetic": 5}}', 'updated ID must be a string'),
    ('panel_ids.json', '{"synthetic": "a", "synthetic": "b"}', 'duplicates a key'),
    ('updated_ids.json', '{"2000": {"synthetic": "a", "synthetic": "b"}}', 'duplicates a key'),
])
def test_wrong_crosswalk_is_retryable_and_does_not_answer(survey, warm, file_name, payload, reason):
    if warm:
        survey.load()
    updated = survey.panel()
    updated.write_text('{}')
    path = updated.with_name(file_name)
    path.write_text(payload)
    checked = survey.country()
    original_cache = survey.cache.read_bytes() if survey.cache.exists() else None
    original_reads = list(survey.reads)
    for _ in range(2):
        with pytest.raises(RuntimeError, match=reason) as caught:
            survey.load(country=checked)
        assert file_name in str(caught.value)
        assert 'synthetic' not in str(caught.value)
        assert not checked._panel_ids_attempted
        assert checked._panel_ids_cache is None and checked._updated_ids_cache is None
        assert list(survey.reads) == original_reads
        assert path.read_text() == payload
        assert (survey.cache.read_bytes() if survey.cache.exists() else None) == original_cache
    path.write_text('{}')
    assert len(survey.load(country=checked)) == 2
    assert checked._panel_ids_attempted and checked.updated_ids == {}


@pytest.mark.parametrize('backend', ['dvc', 'make'])
def test_bad_private_json_does_not_fall_back_to_valid_committed_crosswalk(survey, backend, monkeypatch):
    monkeypatch.setenv('LSMS_BUILD_BACKEND', backend)
    bad = survey.panel()
    committed = survey.country_path / '_' / 'updated_ids.json'
    committed.write_text('{}')
    bad.write_text('{"2000": []}')
    checked = survey.country()
    with pytest.raises(RuntimeError, match='wave mapping must be a JSON object'):
        _ = checked.updated_ids
    assert not checked._panel_ids_attempted
    assert bad.exists() and committed.read_text() == '{}'
    # Repair the same private candidate without replacing the Country object.
    bad.write_text('{"2000": {"synthetic": "canonical"}}')
    assert checked.updated_ids == {'2000': {'synthetic': 'canonical'}}
    assert committed.read_text() == '{}'
