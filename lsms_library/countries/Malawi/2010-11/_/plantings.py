"""Malawi 2010-11 rainy and dimba crop rosters (GH #2575).

The full sample includes the panel. Drop only full-record repeats.
"""
from pathlib import Path

from lsms_library._formatting_leaf import load_callable
from lsms_library.local_tools import to_parquet


def sources():
    return (dict(hh='case_id', prefix='',
                 g='../Data/Full_Sample/Agriculture/ag_mod_g.dta',
                 m='../Data/Full_Sample/Agriculture/ag_mod_m.dta'),)


if __name__ == '__main__':
    build = load_callable(Path(__file__).resolve().parents[2] / '_' / 'malawi_plantings.py',
                          'build_plantings')
    frame, stamp = build('2010-11', sources())
    to_parquet(frame, 'plantings.parquet', cache_hash=stamp)
