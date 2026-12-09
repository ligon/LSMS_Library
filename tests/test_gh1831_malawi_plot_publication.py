"""An unattempted Malawi plot visit is not always verified absence."""
import shutil
from subprocess import CalledProcessError
import sys

import pytest
import yaml

from lsms_library import Country, _country_publication, country, local_tools


WAVES = ['2004-05', '2010-11', '2013-14']
TABLE = 'plot_labor'
LEAF = """from pathlib import Path
import pandas as pd
from lsms_library.local_tools import to_parquet
wave = Path(__file__).resolve().parent.parent.name
row = pd.MultiIndex.from_tuples([(wave, 'inv', '1', 'hired', 'unresolved_observation')],
                                names=['t', 'i', 'plot_id', 'source', 'labor_obs'])
to_parquet(pd.DataFrame({'PersonDays': [7.], 'Wage': [17.]}, index=row), 'plot_labor.parquet')
"""
SCHEMA = {'index': '(t, i, plot_id, source, labor_obs)',
          'PersonDays': 'float', 'Wage': 'float'}


@pytest.mark.skipif(sys.platform != 'linux' or not shutil.which('make'),
                    reason='requires the Linux cooperative GNU Make path')
@pytest.mark.parametrize('case', [
    'owned', 'unreviewed', 'missing-config', 'missing-enrolled', 'hidden-alias',
    'changed-script', 'no-descriptor', 'failed', 'stage', 'wave-fallback',
])
def test_plot_publication_admits_only_verified_absence_and_owned_rows(tmp_path, monkeypatch, case):
    roots = tmp_path / 'countries'
    data = tmp_path / 'data'
    homes = roots / 'Malawi'
    common = homes / '_'
    common.mkdir(parents=True)
    monkeypatch.setenv('LSMS_COUNTRIES_ROOT', str(roots))
    monkeypatch.setenv('LSMS_DATA_DIR', str(data))
    monkeypatch.setenv('LSMS_DATA_ROOT', str(data))
    monkeypatch.setenv('LSMS_BUILD_BACKEND', 'dvc')
    monkeypatch.setenv('LSMS_BUILD_WORKERS', '1')
    monkeypatch.setenv('LSMS_ISSUES_LOG', str(tmp_path / 'issues.log'))
    for key in ('MAKEFILES', 'MAKEFLAGS', 'GNUMAKEFLAGS', 'MFLAGS', 'LSMS_NO_CACHE'):
        monkeypatch.delenv(key, raising=False)
    monkeypatch.setattr(country, '_REBUILD_HISTORY', {})
    monkeypatch.setattr(local_tools, '_warm_dvc_cache_for_feature', lambda *a, **kw: None)

    makefile = common / 'Makefile'
    makefile.write_text('%.parquet: %.py\n\t(cd $(@D) && python ./$(<F))\n')
    scripts = {}
    for wave in WAVES:
        config = homes / wave / '_'
        config.parent.mkdir()
        if wave == WAVES[0] and case == 'missing-config':
            continue
        config.mkdir()
        (config / 'data_info.yml').write_text('{}\n')
        if wave == WAVES[0]:
            continue
        script = config / f'{TABLE}.py'
        script.write_text("raise ValueError('invented failure')\n"
                          if case == 'failed' and wave == WAVES[-1] else LEAF)
        scripts[wave] = country.cached_file_hash(script)
    if case == 'missing-enrolled':
        scripts[WAVES[0]] = scripts[WAVES[1]]  # An absent enrolled script is not a verified zero.
    if case == 'changed-script':
        script.write_text(LEAF + '\n# outside reviewed digest\n')

    declaration = {'make': country._wave_leaf_make_digest(makefile), 'scripts': scripts}
    if case != 'unreviewed':
        declaration['completed_absences'] = WAVES[:1]
    scheme = {'Country': 'Malawi', 'Waves': WAVES,
              'Independent Wave Leaves': {TABLE: declaration}, 'Data Scheme': {TABLE: SCHEMA}}
    if case == 'hidden-alias':
        scheme['wave_folder_map'] = {WAVES[0]: WAVES[1]}
        scheme['Logical Table Waves'] = {TABLE: WAVES[1:]}
    (common / 'data_scheme.yml').write_text(yaml.safe_dump(scheme))

    if case == 'stage':
        (roots / '.dvc').mkdir()
        (roots / '.dvc/config').write_text('[core]\n    no_scm = true\n')
        (roots / 'dvc.yaml').write_text(yaml.safe_dump({'stages': {'materialize': {
            'foreach': {'this-stage': {'country': 'Malawi', 'wave': WAVES[-1], 'table': TABLE}},
            'do': {'cmd': 'false', 'outs': ['stage/plot_labor.parquet']},
        }}}))

    if case == 'no-descriptor':
        consume = country._OwnedWaveScope.consumed

        def unconfirmed(self, wave, *args):
            return None if wave.year == WAVES[-1] else consume(self, wave, *args)

        monkeypatch.setattr(country._OwnedWaveScope, 'consumed', unconfirmed)

    if case == 'wave-fallback':
        getter = country.Wave.grab_data

        def unavailable(self, request, *, _with_origin=False, **kwargs):
            if self.year == WAVES[-1]:
                return (None, 'missing') if _with_origin else None
            return getter(self, request, _with_origin=_with_origin, **kwargs)

        monkeypatch.setattr(country.Wave, 'grab_data', unavailable)

    actor = Country('Malawi')
    if case == 'stage':
        assert actor._resolve_materialize_stages(TABLE, WAVES[-1:])
        assert not actor._resolve_materialize_stages(TABLE, WAVES)
    if case == 'hidden-alias':
        assert actor[WAVES[0]].wave_folder == WAVES[1]
        assert TABLE not in actor[WAVES[0]].data_scheme

    stamps = []
    target = data / 'Malawi/var/plot_labor.parquet'
    stamp = _country_publication.publish

    def receipt(candidate, dest, **kwargs):
        assert dest == target
        stamps.append(kwargs['completed_waves'])
        return stamp(candidate, dest, **kwargs)

    monkeypatch.setattr(_country_publication, 'publish', receipt)
    if case == 'failed':
        with pytest.raises(CalledProcessError):
            actor.plot_labor()
        assert not stamps and not target.exists()
        return

    out = actor.plot_labor()
    assert sorted(out.index.unique('t')) == WAVES[1:]
    assert out['PersonDays'].tolist() == [7., 7.]
    assert stamps == ([WAVES] if case == 'owned' else [])
    assert local_tools.read_parquet_cache_waves(target) == WAVES
