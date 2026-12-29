"""Work questions for all Tanzania NPS persons in 2019-20 (#2275)."""
from pathlib import Path

from lsms_library.local_tools import get_dataframe, get_formatting_functions, to_parquet


if __name__ == '__main__':
    path = Path(__file__).absolute().parents[2] / '_' / 'tanzania_pay.py'
    pay = get_formatting_functions(path, 'tanzania_pay')
    b = get_dataframe(
        '../Data/HH_SEC_B.dta', columns=pay['screen_columns']('2019-20', 'B'),
        convert_categoricals=False,
    )
    e1 = get_dataframe(
        '../Data/HH_SEC_E1.dta', columns=pay['screen_columns']('2019-20', 'E1'),
        convert_categoricals=False,
    )
    e2 = get_dataframe(
        '../Data/HH_SEC_E2.dta', columns=pay['screen_columns']('2019-20', 'E2'),
        convert_categoricals=False,
    )
    screens = pay['employment_screens']('2019-20', B=b, E1=e1, E2=e2)
    to_parquet(screens, 'employment_screens.parquet')
