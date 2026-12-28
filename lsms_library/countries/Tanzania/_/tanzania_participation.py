"""farm_participation, Tanzania (GH #2211): what the wave scripts share.

Mapping and rulings: SkunkWorks/farm_participation.org (sections 1.4 and 3);
idiosyncrasies: CONTENTS.org, "farm_participation: the filter questions".
The shared builder is lsms_library/farm_participation.py.
"""
from dataclasses import replace

import pandas as pd

from lsms_library.countries.Tanzania._.tanzania_nps_plots import (
    Y3_HHID_CORRECTIONS, derive_corrected_y3_hhid)
from lsms_library.farm_participation import INDEX, Question, Source
from lsms_library.local_tools import get_dataframe
from lsms_library.paths import countries_root

HHID_CORRECTION = 'Tanzania::farm_participation::y3-hhid-upd-correction'
R3_FILTERS = 'NPS-R3/FILTERS'
# Round 1's SEC_A_T carries no value labels.  The Year 1 household form
# prints YES..1 / NO..2 beside every one of these questions
# (2008-15/Documentation/NPS-R1/NPS Household Qx - English (Year 1).xls,
# sheet "T CONTACT DETAILS", section T-2).
R1_FORM_CODES = {'1': 'YES', '2': 'NO'}


def raw(path):
    """A source file as stored: no value labels applied, no code decoded."""
    return get_dataframe(path, convert_categoricals=False, missing_codes=False)


def u2_questions(screen, variables, *, long_rains=None, short_rains=None,
                 short_rains_var=None, blank='no-answer'):
    """The household form's filter page (section T-2, V-2 or U-2).

    ``variables`` lists the fields the caller reads, by subject.  The page
    asks every household, so a blank defaults to ``no-answer``.  The round-4
    caller verifies the Extended answers are complete before adding blank
    Refresh rows with ``blank='unobserved'``.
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
    }
    unknown = set(variables) - set(subjects)
    if unknown:
        raise ValueError(f'farm_participation: unknown filter-page subjects {sorted(unknown)}')
    return [Question(activity, reference, 'cover',
                     (Source(screen, variables[subject], blank=blank, **season),))
            for subject, (activity, reference, season) in subjects.items()
            if subject in variables]


def with_form_codes(screen):
    """Round 1's screen with the form's YES..1 / NO..2; refused if the file has labels."""
    held = {v: labels for v, labels in screen.labels.items() if labels}
    if held:
        raise ValueError(f'farm_participation: {screen.name} now has value labels {held}; '
                         f'read them instead of the form')
    return replace(screen, labels={v: dict(R1_FORM_CODES) for v in screen.labels})


def pad(screen, households):
    """``screen`` with a blank row for each of ``households`` it does not hold.

    Both 2014-15 samples publish U-2.  The caller reads Extended's file and
    adds placeholders for Refresh.  They carry the Extended file name in
    ``Question`` and read as ``unobserved``.  Without padding, the builder
    would treat presence in the Refresh agriculture file as evidence of
    a skip, applying the rule for Malawi's two forms.
    """
    missing = pd.Index(sorted(set(households) - set(screen.frame.index)), name='i')
    blank = pd.DataFrame(index=missing, columns=screen.frame.columns, dtype='float64')
    return replace(screen, frame=pd.concat([screen.frame.astype('float64'), blank]))


def inputs_y3_hhid_correction():
    """The round-3 FILTERS rows recorded under an old household key, at the
    table's index, with the recorded ``y3_hhid``, the variable and its code."""
    path = countries_root() / 'Tanzania' / '2008-15' / 'Data' / f'{R3_FILTERS}.dta'
    frame = raw(str(path))
    frame = frame[frame['y3_hhid'].isin(list(Y3_HHID_CORRECTIONS))]
    pieces = [pd.DataFrame({
        't': '2012-13', 'i': [derive_corrected_y3_hhid(h) for h in frame['y3_hhid']],
        'activity': activity, 'reference': reference, 'instrument': instrument, 'visit': 1,
        'y3_hhid': frame['y3_hhid'].to_numpy(), 'variable': variable,
        'code': frame[variable].to_numpy(),
    }) for variable, activity, reference, instrument in (
        ('ag2a_01', 'crops_or_land', 'long_rainy', 'plot-roster'),
        ('lf08_09', 'fishing_or_fish_trading', 'unstated', 'agriculture-module'))]
    return pd.concat(pieces, ignore_index=True).set_index(INDEX)
