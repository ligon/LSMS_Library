"""Malawi 2024-25 rainy and dimba crop rosters (GH #2575).

Use the IHS6 interview in full for the shared IHPS refresh households.
"""
from pathlib import Path

from lsms_library._formatting_leaf import load_callable
from lsms_library.local_tools import to_parquet


def sources():
    return (dict(hh='case_id', prefix='cs-24-',
                 g='../Data/Cross_Sectional/ag_mod_g.dta',
                 m='../Data/Cross_Sectional/ag_mod_m.dta',
                 cover='../Data/Cross_Sectional/hh_mod_a_filt.dta'),
            dict(hh='y5_hhid', prefix='',
                 g='../Data/Panel/ag_mod_g_24.dta',
                 m='../Data/Panel/ag_mod_m_24.dta',
                 cover='../Data/Panel/hh_mod_a_filt_24.dta'))


if __name__ == '__main__':
    build = load_callable(Path(__file__).resolve().parents[2] / '_' / 'malawi_plantings.py',
                          'build_plantings')
    frame, stamp = build('2024-25', sources())
    to_parquet(frame, 'plantings.parquet', cache_hash=stamp)
