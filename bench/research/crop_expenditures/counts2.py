"""How many purchases stand behind the medians quoted in the plan and the issue draft.   python counts2.py DIR"""
import sys

import pandas as pd

import prototype as pt

pd.set_option("display.width", 200, "display.max_rows", 200)
flat, place = pt.read(sys.argv[1], "Mali")
e = pt.evidence(pt.purchases(flat, "Mali"), place)[0]
e["price"] = e.paid / e.q
f = e[e.t.eq("2017-18") & e.input.isin(["Urea", "NPK", "DAP", "Other inorganic"])]
low = f.u.eq("Sac") & f.price.lt(1150)
print(f.assign(kind=f.u.where(~low, "Sac, under 1,150"))[f.u.isin(["Kg", "Sac"])].groupby(["input", "kind"]).price.describe()[["count", "25%", "50%", "75%"]].round(0).to_string())
print("Sac, all inputs but seed:", int((e.t.eq("2017-18") & e.u.eq("Sac") & e.input.ne("Seed")).sum()), "; under 1,150:", int((e.t.eq("2017-18") & e.u.eq("Sac") & e.input.ne("Seed") & e.price.lt(1150)).sum()), "; at 220:", int((e.t.eq("2017-18") & e.u.eq("Sac") & e.price.eq(220)).sum()))
m = e[e.input.str.contains("anure|ompost") & e.u.isin(["Kg", "Kilogramme"])]
print(m.groupby(["t", "input"]).price.describe()[["count", "25%", "50%", "75%"]].round(0).to_string())
