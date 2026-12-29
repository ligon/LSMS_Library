"""What the wiring of crop_expenditures would cost in cache hashes (GH #2395).

Run from the top level of a SCRATCH checkout: ``python hash_cost.py all DIR [ARM ...]`` edits files there, probes
every (country, table) and (country, wave, table) hash in a fresh process per arm, and compares.
Arms: ``yaml`` the data_info.yml entries; one arm per other edit site, each a stub; ``control`` one
no-op statement in ``df_data_grabber``, which must move everything.
"""
import json
import subprocess
import sys
from pathlib import Path


def edit(path, old, new):
    p = Path(path)
    text = p.read_text()
    assert text.count(old) == 1, (path, old, text.count(old))
    p.write_text(text.replace(old, new))


def yaml():
    p = "lsms_library/data_info.yml"
    edit(p, "    crop_disposition: (t, v, i, plot_id, j, season, production_obs, use)\n",
         "    crop_disposition: (t, v, i, plot_id, j, season, production_obs, use)\n"
         "    crop_expenditures: (t, v, i, input, j, grade, u)\n")
    text = Path(p).read_text()
    at = text.index("\n  plot_inputs:\n    Derivation:")
    Path(p).write_text(text[:at] + "\n  crop_expenditures:\n    Expenditure: {type: float, optional: true, monetary: true, additive: true}\n"
                       "    Value: {type: float, optional: true, monetary: true, additive: true}\n"
                       "    Price: {type: float, optional: true, monetary: true}\n" + text[at:])


def module():
    """The new module; it must exist for the other stubs to import."""
    Path("lsms_library/crop_expenditures.py").write_text(
        "def check(**kw):\n    return kw\n\n\ndef derive(country, **kw):\n    return country.plot_inputs()\n")


def scheme():
    """country.py: the derived-table dict and its surfacing in Country.data_scheme."""
    edit("lsms_library/country.py", "    # Deprecated table names: name -> deprecation message\n",
         "    _INPUT_DERIVED = {'crop_expenditures': 'plot_inputs'}\n\n    # Deprecated table names: name -> deprecation message\n")
    edit("lsms_library/country.py", "            **{k: 'household_roster' for k in self._ROSTER_DERIVED},\n        }\n",
         "            **{k: 'household_roster' for k in self._ROSTER_DERIVED},\n"
         "            **({k: v for k, v in self._INPUT_DERIVED.items()} if self.name in ('Burkina_Faso', 'Mali', 'Niger') else {}),\n        }\n")


def listing():
    """The way round it: list the table in dir(), Feature and the catalogue, not in Country.data_scheme."""
    edit("lsms_library/country.py", "            + list(self._ROSTER_DERIVED.keys())\n            + list(self._DEPRECATED.keys())\n",
         "            + list(self._ROSTER_DERIVED.keys())\n            + ['crop_expenditures']\n            + list(self._DEPRECATED.keys())\n")
    edit("lsms_library/feature.py", "    'food_quantities': 'food_acquired',\n}\n",
         "    'food_quantities': 'food_acquired',\n    'crop_expenditures': 'plot_inputs',\n}\n")


def dispatch():
    """country.py: the branch in Country.__getattr__."""
    edit("lsms_library/country.py", "        if name in self.data_scheme or name in self._FOOD_DERIVED or name in self._ROSTER_DERIVED:\n",
         "        if name == 'crop_expenditures':\n            from .crop_expenditures import derive\n"
         "            return lambda **kw: derive(self, **kw)\n"
         "        if name in self.data_scheme or name in self._FOOD_DERIVED or name in self._ROSTER_DERIVED:\n")


def checks():
    """country.py: _check_table_kwargs."""
    edit("lsms_library/country.py", "    _split_labels_arg(labels)\n    if age_cuts is not None:\n",
         "    _split_labels_arg(labels)\n    if name == 'crop_expenditures':\n        from .crop_expenditures import check\n"
         "        check(holdout=holdout)\n    if age_cuts is not None:\n")


def money():
    """currency.py: the default monetary columns."""
    edit("lsms_library/currency.py", '    "plot_labor": frozenset({"Wage", "Cost"}),\n',
         '    "crop_expenditures": frozenset({"Expenditure", "Value", "Price"}),\n    "plot_labor": frozenset({"Wage", "Cost"}),\n')


def registry():
    """derivations.yml: a framework entry."""
    d = Path("lsms_library/derivations.yml")
    text = d.read_text()
    block = text[text.index("::plot_inputs::relabel-sum:"):]
    end = block.index("\n::", 5) if "\n::" in block[5:] else len(block)
    d.write_text(text.rstrip("\n") + "\n\n" + block[:end].replace(
        "::plot_inputs::relabel-sum:", "::crop_expenditures::value-local-median:", 1).rstrip("\n") + "\n")


def control():
    """local_tools.py: one statement in df_data_grabber, every table's YAML reader."""
    import ast
    p = Path("lsms_library/local_tools.py")
    text = p.read_text()
    f = next(n for n in ast.parse(text).body if isinstance(n, ast.FunctionDef) and n.name == "df_data_grabber")
    lines = text.splitlines(keepends=True)
    lines.insert(f.body[1].lineno - 1, "    _no_op = None\n")
    p.write_text("".join(lines))


ARMS = {"base": lambda: None, "yaml": yaml, "module": module, "scheme": scheme, "listing": listing, "dispatch": dispatch,
        "checks": checks, "money": money, "registry": registry, "control": control}


def probe(out):
    from bench.sentinel_audit.hash_probe import probe as base
    from lsms_library._build_registry import build_transforms_fingerprint
    got = base("base")
    names = sorted({k.split("/")[1] for k in got["tables"] if "/" in k})
    got["transforms"] = {t: build_transforms_fingerprint(t) for t in names}
    Path(out).write_text(json.dumps(got, sort_keys=True))


if __name__ == "__main__":
    if sys.argv[1] == "probe":
        probe(sys.argv[2])
        sys.exit()
    out = Path(sys.argv[2])
    out.mkdir(parents=True, exist_ok=True)
    seen = {}
    for arm in ["base", *(sys.argv[3:] or list(ARMS)[1:])]:
        subprocess.run(["git", "checkout", "-q", "--", "lsms_library"], check=True)
        Path("lsms_library/crop_expenditures.py").unlink(missing_ok=True)
        if arm in ("dispatch", "checks"):
            module()
        ARMS[arm]()
        subprocess.run([sys.executable, "-W", "ignore", __file__, "probe", str(out / f"{arm}.json")], check=True)
        seen[arm] = json.loads((out / f"{arm}.json").read_text())
        for part in ("tables", "waves", "transforms"):
            a, b = seen["base"][part], seen[arm][part]
            assert a.keys() == b.keys()
            print(arm, part, "moved", sum(a[k] != b[k] for k in a), "of", len(a),
                  "; not a hash:", sum(v is None or str(v).startswith("error") for v in b.values()), flush=True)
