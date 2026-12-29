"""Exact Tanzania NPS place-name mappings shared by covers and residences."""
import pandas as pd

from lsms_library.local_tools import df_from_orgfile
from lsms_library.paths import countries_root


def _labels(name):
    path = countries_root() / 'Tanzania/_/categorical_mapping.org'
    return df_from_orgfile(str(path), name=name)


def place_label(names, table):
    """Apply the ordinary single-column spelling table, keeping unknowns."""
    labels = _labels(table)
    return names.replace(dict(zip(labels['Original Label'], labels['Preferred Label'])))


def _council_rules():
    rules = _labels('upd_council_names')
    rules['Wave'] = rules['Wave'].str.split(', ')
    rules['Digit'] = pd.to_numeric(rules['Digit'], errors='raise')
    keys = ['Wave', 'Region', 'Digit', 'District']
    records = rules.explode('Wave')
    if (records[keys + ['Preferred Label']].isna().any().any()
            or not records['Digit'].isin(range(1, 10)).all()):
        raise ValueError('Incomplete UPD council rule or invalid district digit')
    return records.set_index(keys, verify_integrity=True)['Preferred Label']


def upd_council_names(wave, region, digit, district):
    """Rename only a confirmed UPD spelling in its recorded context (#2622).

    Apply after the early naming rules, with the reported digit, never a
    digit inferred from the cluster. Keep the original answer on a miss.
    In particular, a name without a digit cannot establish a council.
    """
    if not region.index.equals(district.index) or not digit.index.equals(district.index):
        raise ValueError('Place answers do not have the same row keys')
    if isinstance(wave, str):
        wave = [wave] * len(district)
    lookup = pd.MultiIndex.from_arrays([
        wave, place_label(region, 'Region'), pd.to_numeric(digit, errors='coerce'),
        place_label(district, 'District'),
    ])
    targets = _council_rules().reindex(lookup).set_axis(district.index)
    return district.where(targets.isna(), targets)
