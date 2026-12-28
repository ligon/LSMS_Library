"""Malawi work questions at the current member line (GH #2275)."""

from pathlib import Path

from lsms_library._formatting_leaf import load_callable

_DROP_REFRESH = load_callable(Path(__file__).with_name('malawi.py'), 'drop_ihps24_refreshed')

# Weekly hours are the individual activity screens. Fractional answers occur.
_HOURS = {
    'MW_e08', 'MW_e09', 'MW_e10', 'MW_e11', 'MW_e12',
    'MW_hh_e07', 'MW_hh_e07a', 'MW_hh_e07b', 'MW_hh_e07c',
    'MW_hh_e08', 'MW_hh_e09', 'MW_hh_e10', 'MW_hh_e11', 'MW_hh_e12',
}


class MalawiScreenError(Exception):
    """Fail the build if a whole source is lost or the member key is invalid."""


def employment_screens(df):
    """Keep B and E evidence on separate columns, including off-route answers."""
    idx = df.index
    if (df.empty or list(idx.names) != ['t', 'i', 'pid']
            or idx.get_level_values('t').nunique() != 1
            or not idx.is_unique or idx.to_frame(index=False).isna().any().any()):
        raise MalawiScreenError('Expected one Malawi wave with unique member lines')
    wave = idx.get_level_values('t')[0]
    if wave == '2024-25':
        df = _DROP_REFRESH(df)

    # The outer join can leave every *answer* blank on a present line.
    # Require both files even on the framework's secondary-source fallback.
    markers = ['_roster_member', '_section_member']
    if not all(c in df and df[c].notna().any() for c in markers):
        raise MalawiScreenError('Expected Malawi Modules B and E')
    if df[markers].isna().all(axis=1).any():
        raise MalawiScreenError('Missing both Malawi member lines')
    out = df.drop(columns=markers)
    for field in out:
        if field in {'MW_e02', 'MW_hh_e02'}:
            out[field] = out[field].astype('string').replace('', None)
        elif field == 'MW_B_qx_type':
            out[field] = out[field].astype('string')
        elif field in _HOURS:
            out[field] = out[field].astype('Float64')
        elif field.startswith('MW_'):
            out[field] = out[field].astype('Int16')
        else:
            out[field] = out[field].astype('Int64')

    out['OnRoster'] = df['_roster_member'].notna()
    out['SectionPresent'] = df['_section_member'].notna()
    out['SampleComponent'] = 'IHPS' if wave == '2013-14' else 'IHS'
    if wave >= '2016-17':
        panel = ~out.index.get_level_values('i').str.startswith('cs-')
        out.loc[panel, 'SampleComponent'] = 'IHPS'
    return out
