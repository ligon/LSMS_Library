"""Audit the exact EAC-I seasonal operands after their local code admission."""

from lsms_library.datetime_parse import _record_empty_crop_month, parse_datetime
from mali import _month_num


def eaci_crop_month(series, wave, column):
    # Keep the previously reviewed language and exact-integrality filter.
    # The Gregorian parser on raw labels would newly admit, e.g., English
    # months and digits embedded in otherwise unsupported strings.
    selected = _month_num(series)
    text = series.astype("string").str.strip()
    missing = text.isna() | text.isin(("", "NSP", "Manquant", "Manqant", "99", "99.0"))
    if (wave, column) == ("2014-15", "s1cq11b"):
        # The own cultivation card alone documents 98 / NSP.
        missing |= text.isin(("98", "98.0"))
    prepared = selected.astype(object).mask(
        selected.isna() & ~missing, "<not admitted by the EAC-I month grammar>")
    _record_empty_crop_month(prepared, wave, column, "Mali")
    return parse_datetime(
        prepared, kind="month", calendar="gregorian", country="Mali",
        table="crop_production", wave=wave, wave_folder=wave, column=column,
    ).values
