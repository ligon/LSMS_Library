"""GH #964 (CI job windows-script-build): cold-build real script-path tables and print a platform-independent
fingerprint of each result, so a Windows build can be compared with Linux.

Usage: python build_real.py Uganda:shocks Uganda:assets
Honours PROBE_STRIP (see probe.py) and asserts, when REQUIRE_CONDA_TOOLS=1,
that make/sh/find all resolve inside the active conda environment."""
import os, shutil, sys, time, warnings

# This opt-in belongs to the fixed private wrapper command. Validate before
# tool probing, pandas or library imports, and never fall back to EXPECT.
private = sys.argv[1:2] == ["--private-uganda-windows-pins"]
targets = sys.argv[2:] if private else sys.argv[1:]
expect = None
if private:
    from private_ci_check import (_PRIVATE_WINDOWS_REFERENCE, _PRIVATE_WINDOWS_ROWS,
                                  _private_windows_expect)
    expect = _private_windows_expect(os.environ)
    if expect is None or targets != list(_PRIVATE_WINDOWS_ROWS):
        sys.exit(125)
    # Refer to the reference in this process only, not in library/Make children.
    os.environ.pop(_PRIVATE_WINDOWS_REFERENCE, None)
    os.environ.pop("LSMS_UGANDA_ASSETS_WINDOWS_V2", None)
    os.environ.pop("EXPECT", None)


def detail(*args):
    if not private:
        print(*args)


_strip = [s for s in os.environ.get("PROBE_STRIP", "").split(",") if s]
if _strip:
    os.environ["PATH"] = os.pathsep.join(
        e for e in os.environ["PATH"].split(os.pathsep)
        if not any(s.lower() in e.lower() for s in _strip))
for tool in ("make", "sh", "find"):
    detail(f"{tool:5s}:", shutil.which(tool))
if os.environ.get("REQUIRE_CONDA_TOOLS") == "1":
    prefix = os.environ["CONDA_PREFIX"].lower()
    for tool in ("make", "sh", "find"):
        where = (shutil.which(tool) or "").lower()
        assert where.startswith(prefix), f"{tool} resolves outside the conda env: {where}"

import pandas as pd
import lsms_library as ll
from pathlib import Path
from lsms_library.paths import countries_root

if os.environ.get("REQUIRE_INSTALLED_LIBRARY") == "1":
    # A workflow-level PYTHONPATH can silently substitute its checkout for
    # the wheel even from runner.temp. Verify code AND packaged config.
    workspace = Path(os.environ["GITHUB_WORKSPACE"]).resolve()
    package = Path(ll.__file__).resolve().parent
    assert not package.is_relative_to(workspace), (
        f"expected the installed library, imported checkout {package}")
    import sysconfig
    site_packages = Path(sysconfig.get_path("purelib")).resolve()
    assert package.is_relative_to(site_packages), (
        f"expected installed code under {site_packages}, imported {package}")
    config = Path(countries_root()).resolve()
    assert config == package / "countries", (
        f"expected packaged configs under {package / 'countries'}, got {config}")
    detail("installed code and configs:", package, config)

detail("lsms_library:", ll.__file__, "| data_root:", ll.paths.data_root() if hasattr(ll, "paths") else "?")

failed = False
# EXPECT="Country:table=rows:digest,..." -- the Linux build's result.
if not private:
    expect = {}
    for item in filter(None, os.environ.get("EXPECT", "").split(",")):
        spec, want = item.split("=")
        rows, digest = want.split(":")
        expect[spec] = (int(rows), digest)

# Makefile variable expansion: `$(shell find ...)` silently yields an empty
# list if find mis-parses its pattern, which empties the country targets'
# prerequisites.  Expand the installed Uganda Makefile and check.
import subprocess
mk_dir = Path(ll.__file__).parent / "countries" / "Uganda" / "_"
if shutil.which("make") is None:
    detail("MAKEVARS skipped: make not on PATH (the GH #968 no-make path)")
    r = None
else:
    r = subprocess.run(["make", "-s", "-pn"], cwd=mk_dir, capture_output=True, text=True)
if r is not None:
    plist = next((l.split("=", 1)[1].split() for l in r.stdout.splitlines()
                  if l.startswith(("parquet := ", "parquet = "))), [])
    bad = [l for l in r.stderr.splitlines() if l.startswith("find:")]
    detail(f"MAKEVARS Uganda parquet-list={len(plist)} find-errors={len(bad)}")
    for l in bad[:3]:
        detail("  ", l)
    if not plist or bad:
        failed = True
for spec in targets:
    country, table = spec.split(":")
    t0 = time.time()
    with warnings.catch_warnings(record=True) as w:
        warnings.simplefilter("always")
        try:
            df = getattr(ll.Country(country), table)()
        except Exception as e:  # noqa: BLE001
            if not private:
                print(f"RAISED {spec}: {type(e).__name__}: {e}")
            failed = True
            continue
    flat = df.reset_index()
    flat = flat[sorted(flat.columns)].sort_values(sorted(flat.columns), kind="mergesort").reset_index(drop=True)
    digest = int(pd.util.hash_pandas_object(flat.astype(str), index=False).sum()) & 0xFFFFFFFFFFFF
    waves = sorted(map(str, df.index.get_level_values("t").unique()))
    if private:
        want_rows, want_digest = expect[spec]
        actual_rows = len(df)
        digest_matches = f"{digest:012x}" == want_digest
        digest_flag = "true" if digest_matches else "false"
        print(f"PRIVATE_RESULT {spec} rows={actual_rows} digest_match={digest_flag}")
        if actual_rows != want_rows or not digest_matches:
            failed = True
        continue
    print(f"RESULT {spec} rows={len(df)} cols={df.shape[1]} waves={len(waves)} digest={digest:012x} ({time.time()-t0:.0f}s)")
    if spec in expect and expect[spec] != (len(df), f"{digest:012x}"):
        print(f"MISMATCH {spec}: expected rows={expect[spec][0]} digest={expect[spec][1]}")
        failed = True
    for x in w:
        m = str(x.message)
        if "ake" in m or "script" in m.lower():
            print("  warn:", type(x.message).__name__, m[:200])
sys.exit(1 if failed else 0)
