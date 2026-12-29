"""Remittances and assistance received, Uganda 2011-12 (#2276, #2181)."""
from pathlib import Path

from lsms_library.local_tools import get_dataframe, get_formatting_functions, to_parquet


if __name__ == '__main__':
    # Load the helper whose bytes the Wave fingerprint covers (#1288).
    path = Path(__file__).absolute().parents[2] / '_' / 'uganda_transfers.py'
    build = get_formatting_functions(path, 'uganda_transfers')['private_transfers_for_wave']
    source = get_dataframe('../Data/GSEC11.dta', convert_categoricals=False, missing_codes=False)
    to_parquet(build(source, '2011-12'), 'private_transfers.parquet')
