"""Malawi 2016-17 rainy and dimba crop rosters (GH #2575).

Module D supplies the single eligible rainy crop text in each sample.
"""
from pathlib import Path

from lsms_library._formatting_leaf import load_callable
from lsms_library.local_tools import to_parquet


def sources():
    return (dict(hh='case_id', prefix='cs-17-',
                 g='../Data/Cross_Sectional/ag_mod_g.dta',
                 m='../Data/Cross_Sectional/ag_mod_m.dta',
                 d='../Data/Cross_Sectional/ag_mod_d.dta'),
            dict(hh='y3_hhid', prefix='',
                 g='../Data/Panel/ag_mod_g_16.dta',
                 m='../Data/Panel/ag_mod_m_16.dta',
                 d='../Data/Panel/ag_mod_d_16.dta'))


if __name__ == '__main__':
    build = load_callable(Path(__file__).resolve().parents[2] / '_' / 'malawi_plantings.py',
                          'build_plantings')
    frame, stamp = build('2016-17', sources())
    to_parquet(frame, 'plantings.parquet', cache_hash=stamp)
