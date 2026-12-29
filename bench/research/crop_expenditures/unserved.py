"""Purchase answers in the source files that plot_inputs does not serve.   Run from the checkout's top level."""
import pandas as pd

from lsms_library.local_tools import get_dataframe

C = "lsms_library/countries/"


def num(s):
    return pd.to_numeric(s, errors="coerce")


print("## Niger ECVMA: total paid, 'including payments in kind', beside the quantity bought")
E11, E14 = "Niger/2011-12/Data/NER_2011_ECVMA_v01_M_Stata8/", "Niger/2014-15/Data/NER_2014_ECVMA-II_v02_M_STATA8/"
for wave, f, p, paid, unit, sentinel in (
        ("2011-12 rainy", E11 + "ecvmaas2c_p1.dta", "as02cq", "08b", None, 999999),
        ("2011-12 dry", E11 + "ecvmaas3c_p1.dta", "as03cq", "08b", None, 999999),
        ("2014-15", E14 + "ECVMA2_AS02CP1.dta", "AS02CQ", "08C", "08B", 99999999)):
    a, b = "a" if p.islower() else "A", "b" if p.islower() else "B"
    d, l = (get_dataframe(C + f, convert_categoricals=k) for k in (False, True))
    q, m, used = num(d[p + "08" + a]), num(d[p + paid]), num(d[p + "05" + a])
    ok = q.gt(0) & m.gt(0) & m.lt(sentinel) & d[p + "03"].eq(1)
    print(wave, "used lines", int(d[p + "03"].eq(1).sum()), "; quantity bought", int(q.gt(0).sum()), "; paid", int((m.gt(0) & m.lt(sentinel)).sum()),
          "; both", int(ok.sum()), "; bought equals used", int((ok & q.eq(used)).sum()), "; more than used", int((ok & q.gt(used)).sum()))
    if unit:
        print("   purchase unit equals use unit:", int((ok & d[p + unit].eq(d[p + "05" + b])).sum()), "; purchase units", l.loc[ok, p + unit].astype(str).value_counts().to_dict())
    kg = ok & l[p + (unit or "05" + b)].astype(str).str.lower().str.strip().isin(["kg", "kilogramme", "kilogrammes"])
    g = pd.DataFrame({"input": l[p + "02"].astype(str), "p": m / q})[kg]
    print("   francs per kg", "(unit taken from the use)" if not unit else "", g.groupby("input").p.describe(percentiles=[.25, .5, .75])[["count", "25%", "50%", "75%"]].round(0).query("count >= 20").to_string())
print("\n## Mali 2014-15, household purchase roster (s2d), by kind of input")
import glob
f = [k[:-4] for k in glob.glob(C + "Mali/2014-15/Data/**/EACIS2D_p2.dta.dvc", recursive=True)][0]
d, l = (get_dataframe(f, convert_categoricals=k) for k in (False, True))
x = pd.DataFrame({"input": l.s2dq01.astype(str), "bought": d.s2dq08.eq(1), "q": num(d.s2dq09a).gt(0), "paid": num(d.s2dq09c).gt(0)})
print(x.groupby("input").sum().to_string())
