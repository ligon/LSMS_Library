"""Work questions for all Tanzania NPS persons in 2020-21 (#2275)."""
from pathlib import Path

from lsms_library.local_tools import get_dataframe, get_formatting_functions, to_parquet


if __name__ == '__main__':
    path = Path(__file__).absolute().parents[2] / '_' / 'tanzania_pay.py'
    pay = get_formatting_functions(path, 'tanzania_pay')
    b = get_dataframe(
        '../Data/hh_sec_b.dta', columns=pay['screen_columns']('2020-21', 'B'),
        convert_categoricals=False,
    )
    e1 = get_dataframe(
        '../Data/hh_sec_e1.dta', columns=pay['screen_columns']('2020-21', 'E1'),
        convert_categoricals=False,
    )
    e2 = get_dataframe(
        '../Data/hh_sec_e2.dta', columns=pay['screen_columns']('2020-21', 'E2'),
        convert_categoricals=False,
    )
    screens = pay['employment_screens']('2020-21', B=b, E1=e1, E2=e2)
    to_parquet(screens, 'employment_screens.parquet')
