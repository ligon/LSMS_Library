"""Does get_dataframe return Stata 104/105 legacy system missing (2**333) as a number?"""
import json
import numpy as np
from lsms_library import local_tools as lt
from lsms_library.paths import countries_root
root = countries_root()
cases = {
    'GhanaLSS/1991-92/Data/S8H.DTA': ['s8hq2', 's8hq13', 's8hq14'],
    'GhanaLSS/1998-99/Data/SEC8H.DTA': ['s8hq4', 's8hq9', 's8hq10'],
    'Panama/1997/Data/GAST-A.DTA': ['ga106a', 'ga106b', 'ga106c', 'ga110a', 'ga110b', 'ga111a'],
}
out = {}
for rel, cols in cases.items():
    for convert in (True, False):
        # Native read (GH #1983): the question is what the READER returns, so
        # the missing-code decode must not run first.
        df = lt.get_dataframe(str(root / rel), convert_categoricals=convert,
                              missing_codes=False)
        res = {}
        for c in cols:
            s = df[c]
            num = np.asarray(s.map(lambda x: x if isinstance(x, (int, float)) else np.nan), dtype=float)
            res[c] = dict(dtype=str(s.dtype), n_2_333=int(np.count_nonzero(num == 2.0**333)),
                          n_gt_1e99=int(np.count_nonzero(num > 1e99)), nulls=int(s.isna().sum()))
        out[f'{rel}|convert={convert}'] = res
print(json.dumps(out, indent=1))
