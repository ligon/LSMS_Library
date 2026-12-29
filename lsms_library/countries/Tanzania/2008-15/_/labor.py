"""Section E wage jobs in Tanzania 2008-15 (#2275)."""
from pathlib import Path

from lsms_library.local_tools import get_dataframe, get_formatting_functions, to_parquet


if __name__ == '__main__':
    path = Path(__file__).absolute().parents[2] / '_' / 'tanzania_pay.py'
    pay = get_formatting_functions(path, 'tanzania_pay')
    source = get_dataframe(
        '../Data/upd4_hh_e.dta', columns=pay['source_columns']('2008-15'),
        convert_categoricals=False, missing_codes=False,
    )
    to_parquet(pay['labor'](source, '2008-15'), 'labor.parquet')
