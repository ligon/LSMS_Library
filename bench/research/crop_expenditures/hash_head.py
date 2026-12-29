"""Did the branch move a cache hash?   python hash_head.py BASE HEAD DIR, from the top level of a SCRATCH checkout.

Probes every hash at both commits and at HEAD with one no-op statement in ``df_data_grabber``, which must move
everything (``hash_cost.probe`` and ``hash_cost.control``).
"""
import json
import subprocess
import sys
from pathlib import Path

here = Path(__file__).resolve().parent
base, head, out = sys.argv[1], sys.argv[2], Path(sys.argv[3])
out.mkdir(parents=True, exist_ok=True)
tool = out / "hash_cost.py"                       # a copy, because the checkout of BASE has none
tool.write_text((here / "hash_cost.py").read_text())
sys.path.insert(0, str(out))
import hash_cost  # noqa: E402

got = {}
for arm, commit in (("base", base), ("head", head), ("control", head)):
    subprocess.run(["git", "checkout", "-q", "--force", "--detach", commit], check=True)
    if arm == "control":
        hash_cost.control()
    subprocess.run([sys.executable, "-W", "ignore", str(tool), "probe", str(out / f"{arm}.json")], check=True)
    got[arm] = json.loads((out / f"{arm}.json").read_text())
for arm, against in (("head", "base"), ("control", "head")):
    for part in ("tables", "waves", "transforms"):
        a, b = got[against][part], got[arm][part]
        print(arm, "against", against, part, "moved", sum(a[k] != b[k] for k in a.keys() & b.keys()), "of", len(a.keys() & b.keys()),
              "; only in one:", sorted(a.keys() ^ b.keys())[:5], "; not a hash:", sum(v is None or str(v).startswith("error") for v in b.values()), flush=True)
