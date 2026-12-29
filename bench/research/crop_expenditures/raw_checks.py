"""Two facts plot_inputs does not carry, from the raw files (GH #2395).   Run from the checkout's top level."""
import sys

import pandas as pd

from lsms_library.local_tools import get_dataframe

C = "lsms_library/countries/"
OTHER = ("Engrais inorganiques - Co", "Engrais inorganiques - PN", "Engrais inorganiques - KC",
         "Engrais inorganiques - Ni", "Autres engrais inorganiqu")


def num(s):
    return pd.to_numeric(s, errors="coerce").astype(float)


print("== Mali EAC-I: source lines behind one served purchase")
for wave, name, hh, kind, qty, paid in (
        ("2014-15", "EACIS2D_p2.dta", None, "s2dq01", "s2dq09a", "s2dq09c"),
        ("2017-18", "eaci17_s07bp2.dta", ["grappe", "exploitation"], "s7bq01", "s7bq09a", "s7bq09c")):
    d = get_dataframe(f"{C}Mali/{wave}/Data/{name}").copy()
    if hh is None:
        hh = [c for c in d.columns if c.lower() in ("grappe", "menage", "exploitation")]
    label = d[kind].astype(str).str.strip()
    pooled = label.str.startswith(OTHER) if wave == "2014-15" else (
        label.str.startswith(("Engrais inorganiques", "Autres engrais inorganiques")) & ~label.str.contains("Urée|DAP|NPK"))
    b = d[(num(d[qty]).gt(0) | num(d[paid]).gt(0))].assign(good=label.where(~pooled, "Other inorganic"))
    n = b.groupby([*hh, "good"]).size()
    print(wave, hh, "purchase lines", len(b), "-> served rows", len(n), "; rows summing 2+ lines", int(n.gt(1).sum()),
          "holding", int(n[n.gt(1)].sum()), "lines;", n[n.gt(1)].reset_index().good.value_counts().to_dict())

print("== EHCVM s16b: answers to 'used this input?' and lines")
for country, code in (("Burkina_Faso", "bfa"), ("Mali", "mli"), ("Niger", "ner")):
    for wave, y in (("2018-19", 2018), ("2021-22", 2021)):
        path = f"{C}{country}/{wave}/Data/s16b_me_{code}{y}.dta"
        try:
            d = get_dataframe(path, convert_categoricals=False)
        except Exception as error:                                   # a split Data/ directory
            path = f"{C}{country}/{wave}/Data/Panel/s16b_me_{code}{y}.dta"
            d = get_dataframe(path, convert_categoricals=False)
        print(country, wave, len(d), "lines; used", d.s16bq02.value_counts(dropna=False).to_dict(),
              "; lines per household", round(len(d) / d.groupby(["grappe", "menage"]).ngroups, 1))
sys.stdout.flush()
