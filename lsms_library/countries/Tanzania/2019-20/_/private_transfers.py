"""Section Q receipts in Tanzania 2019-20 (#2276)."""
from pathlib import Path

from lsms_library.local_tools import get_dataframe, get_formatting_functions, to_parquet


if __name__ == '__main__':
    path = Path(__file__).absolute().parents[2] / '_' / 'tanzania_transfers.py'
    helpers = get_formatting_functions(path, 'tanzania_transfers')
    gates, details = helpers['source_columns']('2019-20')
    q1 = get_dataframe('../Data/HH_SEC_Q1.dta', columns=gates,
                       convert_categoricals=False, missing_codes=False)
    q2 = get_dataframe('../Data/HH_SEC_Q2.dta', columns=details,
                       convert_categoricals=False, missing_codes=False)
    table = helpers['private_transfers'](q1, q2, '2019-20')
    to_parquet(table, 'private_transfers.parquet')
