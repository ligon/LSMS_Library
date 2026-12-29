"""Malawi: how far a panel household lives from its 2010 location (GH #2291).

The country ``mapping.py`` binds :func:`household_residence` as the df_edit hook of the
2013-14, 2016-17 and 2019-20 blocks.  Each reads ``dist_to_IHS3location`` (km) from the
IHPS panel cover alone and serves a band, by ruling 24 of 2026-12-23; the kilometres are
in ``derivation_inputs``.

The band is relative to the 2010 baseline.  It is not a move between two interviews,
and says nothing about where the household farms.

:data:`BANDS` is the whole per-round rule.  2019-20 has its own labels because its field
holds 0 or whole kilometres from 5 up: a 0 there covers households the 2016-17 cover
puts 1 to 5 km away.  See ``CONTENTS.org``, "Distance from the 2010 location".
"""
import numpy as np
import pandas as pd


class MalawiResidenceError(Exception):
    """The panel cover is not what :data:`BANDS` was read from (GH #2291)."""


KEY = 'Malawi::household_residence::baseline-distance-band'
BASELINE = '2010-11'
UNRECORDED = 'unrecorded'            # a panel household with no distance
NOT_APPLICABLE = 'not applicable'    # a cross-section household: it has no baseline
DISTANCE = '_dist_to_IHS3location'
COMPONENT = '_component'
PANEL_ID = r'\d{4}-\d{3}'

_THREE = ((1.0, 'at most 1 km'), (5.0, 'over 1 to 5 km'), (np.inf, 'over 5 km'))
#: Wave -> (upper limit in km, included; label), nearest first.
BANDS = {
    '2013-14': _THREE,
    '2016-17': _THREE,
    '2019-20': ((0.0, 'under 5 km'), (np.inf, '5 km or more')),
}
#: Wave -> an open interval of km the released field never enters.
GAPS = {'2019-20': (0.0, 5.0)}

#: Wave -> (panel cover under Data/, its household id)
COVERS = {
    '2013-14': ('HH_MOD_A_FILT_13.dta', 'y2_hhid'),
    '2016-17': ('Panel/hh_mod_a_filt_16.dta', 'y3_hhid'),
    '2019-20': ('Panel/hh_mod_a_filt_19.dta', 'y4_hhid'),
}


def derive_distance_band(km, wave):
    """The band of each distance in ``km``; :data:`UNRECORDED` where it is blank."""
    km = pd.to_numeric(km).astype(float)
    if km.lt(0).any():
        raise MalawiResidenceError(f'Malawi {wave}: a negative distance from the 2010 location')
    if wave in GAPS:
        low, high = GAPS[wave]
        if (km.gt(low) & km.lt(high)).any():
            raise MalawiResidenceError(
                f'Malawi {wave}: a distance between {low:g} and {high:g} km.  The labels of '
                f'this wave rest on there being none; look at the new release.')
    out = pd.Series(UNRECORDED, index=km.index, dtype=object)
    for upper, label in reversed(BANDS[wave]):
        out[km.le(upper)] = label
    return out


def household_residence(df):
    """df_edit hook: arm, baseline wave and distance band, one row a household."""
    waves = sorted(set(df.index.get_level_values('t')))
    if len(waves) != 1 or waves[0] not in BANDS:
        raise MalawiResidenceError(f'Malawi/household_residence: not declared for {waves}')
    wave = waves[0]
    if DISTANCE not in df.columns:
        raise MalawiResidenceError(f'Malawi {wave}: dist_to_IHS3location did not arrive')
    # 2013-14 has one cover and every household is a panel household.
    panel = (df[COMPONENT].eq('IHPS').fillna(False).to_numpy(dtype=bool)
             if COMPONENT in df.columns else np.ones(len(df), dtype=bool))
    shape = (pd.Series(df.index.get_level_values('i'), dtype='string')
             .str.fullmatch(PANEL_ID).fillna(False).to_numpy(dtype=bool))
    if (panel != shape).any():
        raise MalawiResidenceError(
            f'Malawi {wave}: {int((panel != shape).sum())} households whose source file and '
            f'id shape disagree on whether they are panel households')
    km = df[DISTANCE]
    if km[~panel].notna().any():
        raise MalawiResidenceError(f'Malawi {wave}: a cross-section household has a distance')
    # A misspelled variable in a two-file `file:` list arrives as a blank column.
    if not km[panel].notna().any():
        raise MalawiResidenceError(
            f'Malawi {wave}: dist_to_IHS3location is blank for every panel household; '
            f'was it renamed?')
    band = derive_distance_band(km, wave).where(panel, NOT_APPLICABLE)
    return pd.DataFrame({
        'Arm': np.where(panel, 'panel', 'cross-section'),
        'BaselineWave': pd.Series(BASELINE, index=df.index, dtype=object).where(panel, pd.NA),
        'BaselineDistance': band,
        'Derivation': pd.Series(KEY, index=df.index, dtype=object).where(
            panel & km.notna(), pd.NA),
    }, index=df.index)


def inputs_distance_band(wave):
    """Registry ``inputs`` of :data:`KEY`: each panel household's released distance, km."""
    if wave not in COVERS:
        raise ValueError(f'{KEY} is on {sorted(COVERS)}, not {wave!r}')
    from lsms_library.local_tools import format_id, get_dataframe
    from lsms_library.paths import countries_root
    file, hhid = COVERS[wave]
    raw = get_dataframe(str(countries_root() / 'Malawi' / wave / 'Data' / file))
    raw = raw.assign(t=wave, i=raw[hhid].map(format_id)).set_index(['t', 'i'])
    return raw[['dist_to_IHS3location']]
