"""Purchases hidden from the public call and predicted by it: every country and round (GH #2395).

    python hidden.py REPS [TRIAL_PURCHASES TRIAL_SCORES_CSV]

Households are split in five; each fifth is withheld with ``holdout=`` and the price the call gives
to its purchase rows is compared with what it paid.  A row is priced by the first step that serves it,
as in the table.  Rows the table leaves without a price count as not priced.  With the trial's two
files Burkina Faso runs on the trial's own household folds, and beside its column A.
"""
import sys
import warnings

import numpy as np
import pandas as pd

import lsms_library as ll

KEY = ["t", "v", "i", "input", "j", "grade", "u"]


def paid(c):
    """Unit price of each household's complete purchases, one row per table key."""
    p = c.crop_expenditures(view="purchases")
    p = p[p.pair.eq("complete")].reset_index()
    g = p.groupby(KEY)[["Expenditure", "Quantity_purchased"]].sum()
    return (g.Expenditure / g.Quantity_purchased).astype(float).rename("paid").reset_index()


def predict(c, fold):
    """``Price``, ``Price_source`` when the household's own fifth is withheld; *fold* maps household -> fifth."""
    out = []
    for k in range(5):
        ids = list(fold.index[fold.eq(k)])
        d = c.crop_expenditures(holdout=ids)
        out.append(d[d.index.get_level_values("i").isin(ids)].reset_index()[[*KEY, "Price", "Price_source"]])
    return pd.concat(out)


def folds(ids, rep):
    ids = np.sort(ids)
    return pd.Series(np.random.default_rng(20261224 + rep).permutation(np.arange(len(ids)) % 5), index=ids)


def scores(x, by):
    x = x.assign(err=np.abs(np.log(x.Price.astype(float) / x.paid)))
    g = x.groupby([*by, "rep"]).err.agg(purchases="size", priced="count", median="median", far=lambda e: (e > np.log(10)).sum())
    return g.groupby(by).mean().assign(share=lambda d: d.priced / d.purchases).round(4)


if __name__ == "__main__":
    warnings.simplefilter("ignore")
    pd.set_option("display.width", 200, "display.max_rows", 300)
    reps = int(sys.argv[1])
    for name in ("Burkina_Faso", "Mali", "Niger"):
        c = ll.Country(name)
        truth = paid(c)
        x = pd.concat([truth.merge(predict(c, folds(truth.i.unique(), r)), on=KEY).assign(rep=r) for r in range(reps)])
        print("\n####", name, len(truth), "purchase rows")
        print(scores(x, ["t"]).to_string())
        print(scores(x[x.Price.notna()], ["t", "Price_source"]).to_string())
        if name == "Burkina_Faso" and len(sys.argv) > 3:
            P = pd.read_parquet(sys.argv[2])
            P = P[P["sample"].isin(["2018-19", "2021-22"])].reset_index(drop=True)
            # The trial's own ids and goods, found again by cluster, amount and payment.
            view = c.crop_expenditures(view="purchases")
            view = view[view.pair.eq("complete")].reset_index()
            at = ["t", "v", "q", "p"]
            P = P.assign(t=P["sample"], v=P.i.str.split("-").str[0], q=P.q.round(3), p=P.paid.round(1))
            V = view.assign(q=view.Quantity_purchased.astype(float).round(3), p=view.Expenditure.astype(float).round(1))
            m = P[["i", "good", *at]].rename(columns={"i": "i_trial"}).merge(V[["i", "input", "j", *at]], on=at)
            n = m.groupby(["t", "i_trial", "i"]).size().rename("n").reset_index().sort_values("n", ascending=False)
            n = n[~n.duplicated(["t", "i_trial"]) & ~n.duplicated(["t", "i"])]
            usual = m.groupby(["good", "input", "j"]).size().rename("n").reset_index().sort_values("n", ascending=False)
            goods = usual[~usual.duplicated(["input", "j"])][["good", "input", "j"]]
            runs = []
            for r in range(reps):
                f = []
                for s, d in n.groupby("t"):
                    h = folds(P.i[P["sample"].eq(s)].unique(), r)
                    f.append(pd.Series(d.i_trial.map(h).to_numpy(), index=d.i))
                f = pd.concat(f)
                for s in ("2018-19", "2021-22"):
                    of = f[f.index.isin(n.i[n.t.eq(s)])]
                    of = of[~of.index.duplicated(keep="first" if s == "2018-19" else "last")]
                    runs.append(truth[truth.t.eq(s)].merge(predict(c, of), on=KEY).assign(rep=r))
            x = pd.concat(runs).merge(goods, on=["input", "j"])
            a = pd.read_csv(sys.argv[3])
            a = a[a.method.eq("A") & a.part.eq("all") & a.run.eq("main")].rename(columns={"sample": "t"}).set_index(["t", "good"])
            print("\nthe trial's folds; households paired", n.groupby("t").size().to_dict())
            print(scores(x, ["t", "good"]).join(a[["n", "coverage", "med_abs", "med_abs_all"]]).to_string())
            print(scores(x, ["t"]).to_string())
