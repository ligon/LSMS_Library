"""python armcmp.py BEFORE AFTER"""
import sys, pandas as pd
a,b=sys.argv[1:]
for n in ("Burkina_Faso","Mali","Niger"):
    for name in ("plot_inputs","crop_production","cluster_features","household","purchases"):
        x,y=(pd.read_pickle(f"{d}/{n}__{name}.pkl") for d in (a,b))
        try: pd.testing.assert_frame_equal(x,y,check_exact=True); r="identical"
        except AssertionError as e: r="DIFFERENT "+str(e)[:300]
        print(n,name,x.shape,y.shape,r)
    v=[pd.read_pickle(f"{d}/{n}__household.pkl").groupby(level="t")[["Value","Expenditure"]].sum()/1e6 for d in (a,b)]; print(pd.concat(v,axis=1,keys=["before","after"]).round(1).to_string())
