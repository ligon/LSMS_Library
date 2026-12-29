"""Wave-local handling of Niger's 2011–12 ECVMA welfare file."""

from lsms_library.consumption import ConsumptionKeyError
from lsms_library.consumption import melt_aggregates as _melt_aggregates


def welfare_hid(row):
    """Recover the cover's hid. Lowercase pairs in niger.i belong to EHCVM."""
    grappe, menage = row["grappe"], row["menage"]
    if (row.isna().any() or grappe % 1 or menage % 1
            or grappe <= 0 or not 0 < menage < 100):
        raise ConsumptionKeyError("Niger 2011-12 welfare needs positive integer keys and menage < 100")
    return str(100 * int(grappe) + int(menage))


# GH #2585. July/September is the reference for the second-visit food
# adjustment only. These labels describe the released amounts as supplied.
_CONSUMPTION = {
    "series": {
        "dtot": ("total", "household", "year", "temporally adjusted", "July/September"),
        "dalim": ("food", "household", "year", "temporally adjusted", "July/September"),
        "dnali": ("nonfood", "household", "year", None, None),
        "pcexp": ("total", "per capita", "year", "spatially and temporally adjusted", "July/September"),
    },
    "household_size": "hhsize",
}

_CONSUMPTION_EVIDENCE = {
    "dtot": {
        "Component": ("variable-label", "Total expenditures"),
        "Basis, Period, Prices, PriceBase": (
            "documentation", "ECVMA_Information_de_Base_V9_eng §8, PDF pp. 13–14. Annual "
            "household aggregate includes food adjusted to July/September for visit 2."),
    },
    "dalim": {
        "Component": ("variable-label", "Food expenditures"),
        "Basis, Period, Prices, PriceBase": (
            "documentation", "Basic Information §8, pp. 13–14. The second visit's food "
            "enters the annual household amount after adjustment by zone to July/September."),
    },
    "dnali": {
        "Component": ("variable-label", "Non-food expenditures"),
        "Basis, Period": ("documentation", "Basic Information §8, p. 14. Annual household spending."),
        "Prices": ("not-stated", "The guide describes common items. No price base for all nonfood."),
    },
    "pcexp": {
        "Component, Basis, Period, Prices, PriceBase": (
            "documentation", "Basic Information §8, pp. 13–14. Annual per-person welfare includes "
            "the July/September food adjustment and a separate spatial adjustment to Niamey. "
            "The denominator differs from published hhsize by half a person in 467 cases."),
    },
    "hhsize": {"HouseholdSize": ("variable-label", "Household Size")},
}


def consumption(df):
    """Keep the four welfare series and the published household size."""
    return _melt_aggregates(df, **_CONSUMPTION)


def plantings(frame):
    """Niger 2011-12 stand and crop observations (GH #2575)."""
    from lsms_library.countries.Niger._.ecvma_plantings import ecvma_from_yaml
    return ecvma_from_yaml(frame, '2011-12')
