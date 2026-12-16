"""Audit Ethiopia's direct food answers at native line grain (GH #1996).

Run with ``python -m lsms_library.countries.Ethiopia._.food_payment_audit``.
This explicit check reads the original questions, independently of L2. Q2
is absent from the served acquisition table and summing sources would
assume that the household's answers agree, precisely what is at issue.
"""
import pandas as pd

from lsms_library import Country


# Same three operands as each wave's _/food_acquired.py. Those scripts
# execute a build on import. The source selectors are checked against them.
_SECTION_5A = ("hh_s5aq02_a", "hh_s5aq03_a", "hh_s5aq04")
_SECTION_6A = ("s6aq02a", "s6aq03a", "s6aq04")
_SOURCES = {
    "2011-12": ("sect5a_hh_w1.dta", _SECTION_5A),
    "2013-14": ("sect5a_hh_w2.dta", _SECTION_5A),
    "2015-16": ("sect5a_hh_w3.dta", _SECTION_5A),
    "2018-19": ("sect6a_hh_w4.dta", _SECTION_6A),
    "2021-22": ("sect6a_hh_w5.dta", _SECTION_6A),
}


def audit_food_payments(wave=None):
    """Summarize positive Q4 payments by wave and purchase quantity (Q3).

    Pass one wave label or omit it for all waves. The last two columns
    count and sum a subset of the first two, where the payment happens to
    equal the numeric Q2 consumption quantity. This coincidence does not
    establish an error. No unit filter, imputation or correction is applied.
    """
    country = Country("Ethiopia")
    rows = []
    waves = country.waves if wave is None else [wave]
    for t in waves:
        file, columns = _SOURCES[t]
        frame = country[t].sources.read(file, columns=columns)
        q2, q3, q4 = (pd.to_numeric(frame[k]).astype(float) for k in columns)
        paid = q4.gt(0)
        matches = q4.eq(q2)
        for status, mask in (("zero", q3.eq(0)), ("blank", q3.isna()),
                             ("positive", q3.gt(0)), ("negative", q3.lt(0))):
            selected = paid & mask
            overlap = selected & matches
            rows.append(dict(wave=t, q3=status, payments=selected.sum(),
                             etb=q4[selected].sum(), q2_matches=overlap.sum(),
                             q2_match_etb=q4[overlap].sum()))
    return pd.DataFrame(rows).set_index(["wave", "q3"])


if __name__ == "__main__":
    print(audit_food_payments().to_string(float_format="{:.2f}".format))
