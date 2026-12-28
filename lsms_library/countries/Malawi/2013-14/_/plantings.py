"""Malawi 2013-14 rainy and dimba crop rosters (GH #2575).

The crop code in M is ag_m0c. M0B is a name.
"""
from pathlib import Path

from lsms_library._formatting_leaf import load_callable
from lsms_library.local_tools import to_parquet


def sources():
    return (dict(hh='y2_hhid', prefix='',
                 g='../Data/AG_MOD_G_13.dta', m='../Data/AG_MOD_M_13.dta'),)


if __name__ == '__main__':
    build = load_callable(Path(__file__).resolve().parents[2] / '_' / 'malawi_plantings.py',
                          'build_plantings')
    frame, stamp = build('2013-14', sources())
    to_parquet(frame, 'plantings.parquet', cache_hash=stamp)
