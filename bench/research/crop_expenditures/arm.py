"""Cold builds of the tables behind crop_expenditures, saved for a comparison.   python arm.py DIR"""
import sys, warnings, subprocess
import lsms_library as ll
warnings.simplefilter("ignore"); out=sys.argv[1]
print(ll.__file__, subprocess.check_output(["git","rev-parse","HEAD"],text=True).strip())
for n in ("Burkina_Faso","Mali","Niger"):
    c=ll.Country(n)
    for name,d in (("plot_inputs",c.plot_inputs()),("crop_production",c.crop_production()),("cluster_features",c.cluster_features()),("household",c.crop_expenditures()),("purchases",c.crop_expenditures(view="purchases"))):
        d.to_pickle(f"{out}/{n}__{name}.pkl"); print(n,name,d.shape,flush=True)
