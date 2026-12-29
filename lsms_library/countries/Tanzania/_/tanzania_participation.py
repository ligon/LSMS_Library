"""farm_participation, Tanzania (GH #2211): what the wave scripts share.

Mapping and rulings: SkunkWorks/farm_participation.org (sections 1.4 and 3);
idiosyncrasies: CONTENTS.org, "farm_participation: the filter questions".
The shared builder is lsms_library/farm_participation.py.
"""
from dataclasses import replace

import pandas as pd

from lsms_library.countries.Tanzania._.tanzania_nps_plots import (
    Y3_HHID_CORRECTIONS, derive_corrected_y3_hhid)
from lsms_library.farm_participation import INDEX, Question, Source, label_class
from lsms_library.local_tools import get_dataframe
from lsms_library.paths import countries_root

HHID_CORRECTION = 'Tanzania::farm_participation::y3-hhid-upd-correction'
R3_FILTERS = 'NPS-R3/FILTERS'
R3_HOUSEHOLD = 'NPS-R3/HH_SEC_U2'
U2_FIELDS = {'cultivate': 'hh_u201', 'not_cultivated': 'hh_u202', 'long_rains': 'hh_u203',
             'short_rains': 'hh_u204', 'livestock': 'hh_u206', 'fishing': 'hh_u207',
             'fish_trading': 'hh_u208'}
# Round 1's SEC_A_T carries no value labels.  The Year 1 household form
# prints YES..1 / NO..2 beside every one of these questions
# (2008-15/Documentation/NPS-R1/NPS Household Qx - English (Year 1).xls,
# sheet "T CONTACT DETAILS", section T-2).
R1_FORM_CODES = {'1': 'YES', '2': 'NO'}


def raw(path):
    """A source file as stored: no value labels applied, no code decoded."""
    return get_dataframe(path, convert_categoricals=False, missing_codes=False)


def u2_questions(screen, variables, *, long_rains=None, short_rains=None,
                 short_rains_var=None, other_samples=()):
    """The household form's filter page (section T-2, V-2 or U-2).

    ``variables`` lists the fields the caller reads, by subject.  The page
    asks every household, so a blank on the form is ``no-answer``. A missing
    form (e.g. a round-3 FILTERS household outside the cover) is unobserved.
    The two round-4 samples answer the same questions in separate files.
    """
    subjects = {
        'cultivate': ('crops', 'current', {}),
        'not_cultivated': ('land_not_cultivated', 'current', {}),
        'long_rains': ('crops_or_land', 'long_rainy', {'season': long_rains}),
        'short_rains': ('crops_or_land', 'short_rainy',
                        {'season': short_rains, 'season_var': short_rains_var}),
        'livestock': ('livestock', '12_months', {}),
        'fishing': ('fishing', '12_months', {}),
        'fish_trading': ('fish_trading', '12_months', {}),
        'fishing_or_fish_trading': ('fishing_or_fish_trading', '12_months', {}),
    }
    unknown = set(variables) - set(subjects)
    if unknown:
        raise ValueError(f'farm_participation: unknown filter-page subjects {sorted(unknown)}')
    return [Question(activity, reference, 'cover',
                     tuple(Source(name, variables[subject], absent=(), **season)
                           for name in (screen, *other_samples)))
            for subject, (activity, reference, season) in subjects.items()
            if subject in variables]


def with_form_codes(screen):
    """Round 1's screen with the form's YES..1 / NO..2; refused if the file has labels."""
    held = {v: labels for v, labels in screen.labels.items() if labels}
    if held:
        raise ValueError(f'farm_participation: {screen.name} now has value labels {held}; '
                         f'read them instead of the form')
    return replace(screen, labels={v: dict(R1_FORM_CODES) for v in screen.labels})


def check_household_screen(screen, households, variables):
    """Rounds 2–4 have one complete page per household in the given sample."""
    if not screen.frame.index.is_unique or set(screen.frame.index) != set(households):
        raise ValueError(f'farm_participation: {screen.name} does not match its household list')
    for var in variables:
        labels = {k: label_class(v) for k, v in screen.labels[var].items()}
        if labels != {'1': 'yes', '2': 'no'} or not screen.frame[var].isin([1, 2]).all():
            raise ValueError(f'farm_participation: review codes and labels of {screen.name}.{var}')


def round_3_ids(frame, name):
    """Both original forms use both old keys. The UPD uses the new ones."""
    original = frame['y3_hhid']
    ids = original.map(derive_corrected_y3_hhid)
    if not ids.is_unique or not set(Y3_HHID_CORRECTIONS).issubset(original):
        raise ValueError(f'farm_participation: review the round-3 corrections in {name}')
    return ids


def round_3_questions():
    """One mapping for both the build and the corrected rows' raw inputs."""
    season = 'long rainy season 2012'
    return [
        *u2_questions(R3_HOUSEHOLD, U2_FIELDS, long_rains=season),
        Question('crops_or_land', 'long_rainy', 'plot-roster',
                 (Source(R3_FILTERS, 'ag2a_01', season=season, blank='unobserved', absent=()),)),
        # Section 8 Q9 repeats the enumerator's referral on p. 2 Q23.
        # It includes processing and cannot substitute for household Q7 or Q8.
        Question('fishing_or_fish_trading_or_processing', '12_months', 'agriculture-module',
                 (Source(R3_FILTERS, 'lf08_09', blank='unobserved', absent=()),)),
    ]


def inputs_y3_hhid_correction():
    """The original household keys, variables and codes from both R3 files."""
    folder = countries_root() / 'Tanzania' / '2008-15' / 'Data'
    frames = {}
    for name in (R3_HOUSEHOLD, R3_FILTERS):
        frame = raw(str(folder / f'{name}.dta'))
        frame.index = round_3_ids(frame, name)
        frames[name] = frame.loc[frame['y3_hhid'].isin(list(Y3_HHID_CORRECTIONS))]
    pieces = []
    for question in round_3_questions():
        source, = question.sources
        rows = frames[source.screen]
        pieces.append(pd.DataFrame({
            't': '2012-13', 'i': rows.index, 'activity': question.activity,
            'reference': question.reference, 'instrument': question.instrument,
            'visit': question.visit, 'y3_hhid': rows['y3_hhid'].to_numpy(),
            'variable': source.var, 'code': rows[source.var].to_numpy(),
        }))
    return pd.concat(pieces, ignore_index=True).set_index(INDEX)
