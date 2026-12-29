"""Senegal 2018-19 household activity screens (GH #2211)."""
from mapping import i

from lsms_library.ehcvm_participation import from_files
from lsms_library.local_tools import to_parquet


def build_wave():
    # Use this wave's household formatter. The framework performs the ID walk.
    return from_files('Senegal', '2018-19', i, [
        '../Data/s00_me_sen2018.dta',
        '../Data/s16a_me_sen2018.dta',
        '../Data/s17_me_sen2018.dta',
        '../Data/s18_1_me_sen2018.dta',
    ])


if __name__ == '__main__':
    to_parquet(build_wave(), 'farm_participation.parquet')
