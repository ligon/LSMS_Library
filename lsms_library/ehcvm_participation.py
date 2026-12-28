"""Released EHCVM household activity screens (GH #2211).

The first rounds carry 16A.00 on parcel rows and 17.00 on species rows.
An empty roster cannot tell us whether a household was asked. Some later
rounds release explicit negatives on every household. Keep both patterns,
and only include questions with released answers. See the country CONTENTS
files for the form and campaign comparisons.
"""
from __future__ import annotations

from dataclasses import replace
from pathlib import Path
from typing import NamedTuple

from ._participation_files import FRENCH_ANIMALS, livestock_labels, split_files
from .farm_participation import TABLE, Question, Source, build, check_spine, load_spine, read_screen
from .local_tools import get_dataframe
from .paths import countries_root


# Validate the complete value-label card before interpreting 17.00 as binary.
# Several 2018 files truncate the affirmative, Mali truncates both labels.
_SHORT = {**FRENCH_ANIMALS, '1': FRENCH_ANIMALS['1'].removesuffix('age')}
_MALI = {'1': 'Poss', '2': 'Ne poss', '-999999999': 'missing'}
_PORTUGUESE = {
    '1': 'Possui animais que confiou ou criou animais que lhe pertenciam ou que '
         'pertenciam ao outro agregado familiar',
    '2': 'Não possui e não cria animais',
}


class _Release(NamedTuple):
    """Keep the option dictionaries and groups in the build fingerprint."""
    suffix: str
    # Fieldwork groups where the campaign label agrees with the instruments.
    groups: tuple[int, ...]
    livestock: dict[str, str] | None
    fishing: bool
    directory: str = 'Data'


# Burkina Faso and Mali 2021–22 keep their original producers. In particular,
# neither has a released 18.01 answer. Togo names its first wave simply 2018.
_RELEASES = {
    ('Burkina_Faso', '2018-19'): _Release('bfa2018', (), _SHORT, False),
    ('Mali', '2018-19'): _Release('mli2018', (1,), _MALI, True),
    ('Niger', '2018-19'): _Release('ner2018', (1,), FRENCH_ANIMALS, False),
    ('Niger', '2021-22'): _Release('ner2021', (1, 2), None, False),
    ('Benin', '2018-19'): _Release('ben2018', (1,), _SHORT, True),
    ('Benin', '2021-22'): _Release('ben2021', (1, 2), None, True),
    ('Senegal', '2018-19'): _Release('sen2018', (1, 2), FRENCH_ANIMALS, True),
    ('Senegal', '2021-22'): _Release('sen2021', (1, 2), None, True),
    ('Togo', '2018'): _Release('tgo2018', (1,), _SHORT, True, 'Data1'),
    ('Togo', '2021-22'): _Release('tgo2021', (1, 2), None, False),
    ('CotedIvoire', '2018-19'): _Release('CIV2018', (1,), FRENCH_ANIMALS, True, 'Data/Menage'),
    ('CotedIvoire', '2021-22'): _Release('civ2021', (1, 2), FRENCH_ANIMALS, True),
    ('Guinea-Bissau', '2018-19'): _Release('gnb2018', (), _PORTUGUESE, True),
    ('Guinea-Bissau', '2021-22'): _Release('gnb2021', (1, 2), None, True),
}


# YAML file markers. Every input carries grappe, even on a blank screen.
def _fp_cover(value):
    return 's00'


def _fp_crops(value):
    return 's16a'


def _fp_livestock(value):
    return 's17'


def _fp_fishing(value):
    return 's18_1'


def _fields(wave, release):
    fields = {'s00': 's00q08', 's16a': 's16aq00' if wave == '2021-22' else 's16Aq00'}
    if release.livestock:
        fields['s17'] = 's17q00'
    if release.fishing:
        fields['s18_1'] = 's18q01'
    return fields


def _paths(country, wave, release, fields):
    folder = countries_root() / country / wave / release.directory
    return {name: folder / f'{name}_me_{release.suffix}.dta' for name in fields}


def from_yaml(country, wave, df):
    """The file list supplies raw codes and the wave's own formatted i."""
    release = _RELEASES[country, wave]
    fields = _fields(wave, release)
    parts = split_files(df, wave, {name: (var, 'vague') for name, var in fields.items()})
    return _build(country, wave, parts, _paths(country, wave, release, fields))


def from_files(country, wave, formatter, filenames):
    """Burkina Faso and Senegal declare literal source paths in wave scripts."""
    release = _RELEASES[country, wave]
    fields = _fields(wave, release)
    paths = _paths(country, wave, release, fields)
    expected = {Path('..') / release.directory / path.name for path in paths.values()}
    if set(map(Path, filenames)) != expected or len(paths) != len(filenames):
        raise ValueError(f'{TABLE} {country} {wave}: unexpected file list')
    parts = {}
    for name, path in paths.items():
        df = get_dataframe(str(path), convert_categoricals=False, missing_codes=False)
        keys = df[['grappe', 'menage']]
        if keys.isna().any().any():
            raise ValueError(f'{TABLE} {country} {wave}: incomplete {name} key')
        parts[name] = df[['vague', fields[name]]].assign(i=keys.apply(formatter, axis=1))
    return _build(country, wave, parts, paths)


def _build(country, wave, parts, paths):
    release = _RELEASES[country, wave]
    fields = _fields(wave, release)
    cover = parts['s00'].set_index('i')
    where = f'{TABLE} {country} {wave}'
    if cover.index.hasnans or not cover.index.is_unique:
        raise ValueError(f'{where}: a blank or repeated cover household')
    if not cover['vague'].isin([1, 2]).all():
        raise ValueError(f'{where}: unknown fieldwork group')
    status = cover['s00q08']
    # Eleven Senegalese interviews have no selection/replacement result, but
    # all have dates, roster, fishing form and sample weight. See CONTENTS.org.
    blanks = 11 if (country, wave) == ('Senegal', '2018-19') else 0
    if status.isna().sum() != blanks or not status.dropna().isin([1, 2, 3]).all():
        raise ValueError(f'{where}: review s00q08 interview results')
    interviewed = status.isin([1, 2]) | status.isna()
    spine = cover.index[interviewed]
    screens = {}
    questions = []
    for name, var in fields.items():
        if name == 's00':
            continue
        part = parts[name]
        if part[var].isna().all():
            raise ValueError(f'{where}: no released {var} answers')
        if not part['i'].isin(spine).all():
            raise ValueError(f'{where}: {name} household outside interviewed cover')
        if not part['vague'].isin([1, 2]).all() or not part['vague'].eq(
                part['i'].map(cover['vague'])).all():
            raise ValueError(f'{where}: {name} fieldwork group differs from cover')
        screen = read_screen(paths[name].stem, paths[name], frame=part, ids=part['i'],
                             columns=[var])
        # Each file is a separate module. Presence in one never proves a
        # skip in another. Blank questions have no released routing flag.
        source = Source(name, var, absent=(), blank='unobserved')
        if name == 's16a':
            # Vague identifies the form version only. It is neither a visit
            # number nor evidence of an answer. Use no period on disputes.
            season = '2021/22' if wave == '2021-22' else '2017/18'
            periods = part['vague'].map({group: season for group in release.groups})
            periods = periods.where(part[var].notna())
            screen = replace(screen, frame=screen.frame.assign(_campaign=periods.to_numpy()))
            source = replace(source, season_var='_campaign')
            question = Question('crops', 'campaign', 'plot-roster', (source,))
        elif name == 's17':
            screen = livestock_labels(screen, var, release.livestock)
            question = Question('livestock', '12_months', 'agriculture-module', (source,))
        else:
            question = Question('fishing', '12_months', 'agriculture-module', (source,))
        screens[name] = screen
        questions.append(question)
    result, counts = build(wave, spine, screens, questions)
    check_spine(wave, counts, (~interviewed).sum(), load_spine(countries_root() / country))
    return result
