"""Work questions for all Tanzania NPS persons in 2008-15 (#2275)."""
from pathlib import Path

from lsms_library.local_tools import get_dataframe, get_formatting_functions, to_parquet


if __name__ == '__main__':
    path = Path(__file__).absolute().parents[2] / '_' / 'tanzania_pay.py'
    pay = get_formatting_functions(path, 'tanzania_pay')
    b = get_dataframe(
        '../Data/upd4_hh_b.dta', columns=pay['screen_columns']('2008-15', 'B'),
        convert_categoricals=False,
    )
    e = get_dataframe(
        '../Data/upd4_hh_e.dta', columns=pay['screen_columns']('2008-15', 'E'),
        convert_categoricals=False,
    )
    screens = pay['employment_screens']('2008-15', B=b, E=e)
    to_parquet(screens, 'employment_screens.parquet')
