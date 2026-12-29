"""Input checks shared by the EHCVM and EAC-I participation screens (#2211)."""
from dataclasses import replace

from .farm_participation import TABLE, read_screen


def split_files(df, wave, fields):
    """Recover the file of each row in a YAML file list, including blank rows.

    A column missing from one file in the list becomes NaN. Check its origin
    and refuse a wholly missing column before interpreting individual blanks.
    The markers are assigned independently of the answers, as in Mali 2021–22.
    """
    rows = df.reset_index()
    variables = set().union(*fields.values())
    missing = (variables | {'i', 't', '_fp_file'}) - set(rows)
    if missing:
        raise ValueError(f'{TABLE} {wave}: missing columns {sorted(missing)}')
    if not rows['t'].isin([wave]).all():
        raise ValueError(f'{TABLE} {wave}: a row of another wave')
    origin = rows.pop('_fp_file')
    if not origin.isin(fields).all():
        raise ValueError(f'{TABLE} {wave}: unknown source file')
    parts = {}
    for name, own in fields.items():
        part = rows.loc[origin.eq(name)]
        if part.empty:
            raise ValueError(f'{TABLE} {wave}: no {name} rows')
        for var in variables:
            has_value = part[var].notna().any()
            if var in own and not has_value:
                raise ValueError(f'{TABLE} {wave}: no {var} on any {name} row')
            if var not in own and has_value:
                raise ValueError(f'{TABLE} {wave}: {var} on a {name} row')
        parts[name] = part
    return parts


def passage_screens(df, wave, country_dir, fields, first, second):
    """EAC-I releases one cover for each passage with the same set of keys."""
    parts = split_files(df, wave, fields)
    folder = country_dir / wave / 'Data'
    screens = {name: read_screen(name, folder / f'{name}.dta', ids=part['i'],
                                 frame=part, columns=fields[name])
               for name, part in parts.items()}
    a, b = (screens[name].frame.index for name in (first, second))
    if not (a.is_unique and b.is_unique and set(a) == set(b)):
        raise ValueError(f'{TABLE} {wave}: covers must have the same unique households')
    return screens


# Exact 17.00 dictionary, also used by EAC-I 2017–18 Q8A.00.
FRENCH_ANIMALS = {
    '1': "Possède des animaux qu'il a confié, ou élevé des animaux qui lui appartiennent "
         "ou qui appartiennent à un autre ménage",
    '2': "Ne possède et n'élève pas d'animaux",
}


def livestock_labels(screen, var, expected=None):
    """Translate only a reviewed source dictionary, preserving the raw codes."""
    if expected is None:
        # Refer to the complete EAC-I card here, inside the build fingerprint.
        expected = FRENCH_ANIMALS
    if screen.labels.get(var) != expected:
        raise ValueError(f'{TABLE}: review changed value labels of {screen.name}.{var}')
    labels = {**expected, '1': 'Oui', '2': 'Non'}
    return replace(screen, labels={**screen.labels, var: labels})
