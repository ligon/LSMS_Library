"""Section E wage jobs in Tanzania 2019-20 (#2275)."""
from pathlib import Path

from lsms_library.local_tools import get_dataframe, get_formatting_functions, to_parquet


if __name__ == '__main__':
    path = Path(__file__).absolute().parents[2] / '_' / 'tanzania_pay.py'
    pay = get_formatting_functions(path, 'tanzania_pay')
    source = get_dataframe(
        '../Data/HH_SEC_E1.dta', columns=pay['source_columns']('2019-20'),
        convert_categoricals=False, missing_codes=False,
    )
    to_parquet(pay['labor'](source, '2019-20'), 'labor.parquet')
