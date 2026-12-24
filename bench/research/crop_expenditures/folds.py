"""The trial's own folds, priced by this table's ladder from this table's purchase view.   python folds.py DIR TRIAL_PURCHASES TRIAL_SCORES_CSV

The trial's file is used for its household folds and nothing else: each of its purchases is found again in the
purchase view, and the evidence, the places and the ladder are ours.  Compared with its column A, with and without its screen.
"""
import sys

import numpy as np
import pandas as pd

import prototype as pt

pd.set_option("display.width", 220, "display.max_rows", 200)
flat, place = pt.read(sys.argv[1], "Burkina_Faso")
e = pt.evidence(pt.purchases(flat, "Burkina_Faso"), place)[0].reset_index(drop=True)
P = pd.read_parquet(sys.argv[2])
P = P[P["sample"].isin(["2018-19", "2021-22"])].reset_index(drop=True)
P["grappe"], e["grappe"] = P.i.str.split("-").str[0], e.v.astype(str)
P["q3"], e["q3"], P["paid1"], e["paid1"] = P.q.round(3), e.q.round(3), P.paid.round(1), e.paid.round(1)
P["trial"], e["ours"] = P.index, e.index
line = ["grappe", "q3", "paid1"]
x = P.rename(columns={"sample": "t", "i": "i_trial"})[["t", "i_trial", "good", "trial", "unit", *line]].merge(e[["t", "i", "input", "crop", "u", "ours", *line]], on=["t", *line])
# 2021-22 households carry their 2018-19 ids in the library: pair households by the purchases they share
n = x.groupby(["t", "i_trial", "i"]).trial.nunique().rename("shared").reset_index().sort_values("shared", ascending=False)
n = n[~n.duplicated(["t", "i_trial"]) & ~n.duplicated(["t", "i"])]
x = x.merge(n[["t", "i_trial", "i"]], on=["t", "i_trial", "i"])
usual = x.groupby(["good", "input", "crop"]).size()
x["usual"] = usual.reindex(pd.MultiIndex.from_frame(x[["good", "input", "crop"]])).to_numpy()
x = x.sort_values("usual", ascending=False)
m = x[~x.duplicated("trial")]
m = m[~m.duplicated("ours")]
print("trial purchases", len(P), "; ours", len(e), "; paired", len(m), "; households", m.groupby("t").i_trial.nunique().to_dict())
print("unit pairs:", m.groupby(["unit", "u"]).size().sort_values(ascending=False).head(12).to_dict())
pairs = m.groupby(["good", "input", "crop"]).size()
print("goods matched to more than one of ours:", pairs[pairs.groupby("good").transform("size").gt(1)].to_dict())
e = e.loc[m.ours].assign(good=m.good.to_numpy(), fold_id=m.i_trial.to_numpy()).reset_index(drop=True)
rows = []
for rep in range(10):
    k = pd.Series(-1, index=e.index)
    for s in ("2018-19", "2021-22"):
        h = np.sort(P.i[P["sample"].eq(s)].unique())
        f = dict(zip(h, np.random.default_rng(20261224 + rep).permutation(np.arange(len(h)) % 5)))
        k = k.where(e.t.ne(s), e.fold_id.map(f).fillna(-1).astype(int))
    for screen in (False, True):
        err = pd.Series(np.nan, index=e.index)
        for j in range(5):
            ev, tg = e[k.ne(j)], e[k.eq(j)]
            if screen:
                ev = ev[~pt.screened(ev)]
            err[k.eq(j)] = np.abs(np.log(pt.ladder(ev, tg, "u")[0] / tg.price.to_numpy()))
        rows.append(e[["t", "good"]].assign(err=err, rep=rep, run="main" if screen else "no screen"))
a = pd.concat(rows)
s = pd.read_csv(sys.argv[3])
s = s[s.method.eq("A") & s.part.eq("all")]
g = a.groupby(["run", "t", "good", "rep"]).err.agg(["size", "count", "median"]).groupby(["run", "t", "good"]).mean()
allg = a.groupby(["run", "t", "rep"]).err.agg(["size", "count", "median"]).groupby(["run", "t"]).mean()
for run in ("no screen", "main"):
    t = s[s.run.eq(run)].set_index(["sample", "good"])
    x = g.loc[run].rename_axis(["sample", "good"]).join(t[["n", "coverage", "med_abs", "med_abs_all"]], how="inner")
    x["coverage here"] = x["count"] / x["size"]
    x = x.rename(columns={"median": "here", "med_abs_all": "trial, all it priced", "med_abs": "trial, common rows"})
    print("\n", run); print(x[["size", "n", "coverage here", "coverage", "here", "trial, all it priced", "trial, common rows"]].round(4).to_string())
    print("all purchases here:", allg.loc[run].round(4).to_dict("index"), "; trial 'All goods':", t[t.index.get_level_values("good").str.contains("ll goods")][["n", "med_abs", "med_abs_all"]].to_dict("index"))
