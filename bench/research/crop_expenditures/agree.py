"""First look at step 2's test: each Burkina purchase priced from the other households.   python agree.py DIR TRIAL_SCORES_CSV"""
import sys

import numpy as np
import pandas as pd

import prototype as pt

flat, place = pt.read(sys.argv[1], "Burkina_Faso")
same, _ = pt.evidence(pt.purchases(flat, "Burkina_Faso"), place)
same = same.reset_index(drop=True)
got, level, n = pt.ladder(same, same, "u")
same["err"] = np.abs(np.log(got / same.price))
same["good"] = np.where(same.input.eq("Seed"), "Seed: " + same.crop, same.input)
mine = same.groupby(["t", "good"]).agg(n=("err", "size"), priced=("err", "count"), med_abs=("err", "median")).round(3)
s = pd.read_csv(sys.argv[2])
s = s[s.method.eq("A") & s.part.eq("all")]
theirs = s.pivot_table(index=["sample", "good"], columns="run", values=["n", "med_abs"]).round(3)
names = {"Seed: Niébé": "Seed: cowpea", "Seed: Arachide": "Seed: groundnut", "Seed: Coton": "Seed: cotton", "Seed: Maïs": "Seed: maize",
         "Organic manure": "Manure"}
mine = mine.rename(index=names, level=1)
theirs.columns = [f"trial {b} {a}" for a, b in theirs.columns]
theirs.index.names = ["t", "good"]
print(mine.join(theirs, how="inner").to_string())
print("purchases", len(same), "; goods in each round", same.groupby("t").good.nunique().to_dict())
