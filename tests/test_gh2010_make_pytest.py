"""Exercise the pytest recipes alone, never setup, cache clearing or tagging."""
import os
from pathlib import Path
import shutil
import subprocess

import pytest


MAKEFILE = Path(__file__).resolve().parents[1] / "Makefile"
CONTROL = (
    "MAKELEVEL", "MAKEFLAGS", "MFLAGS", "GNUMAKEFLAGS", "MAKEOVERRIDES",
    "MAKEFILES", "MAKE_TERMOUT", "MAKE_TERMERR",
)
ARGS = "-n 2 --dist=loadfile"
pytestmark = pytest.mark.skipif(shutil.which("make") is None, reason="requires GNU Make")


@pytest.mark.parametrize("preinclude", [False, True])
@pytest.mark.parametrize("target, expected", [
    ("test", f"run pytest {ARGS}"),
    ("test-full", f"run pytest {ARGS} --rebuild-caches"),
    ("retest", f"run pytest {ARGS} --lf -x"),
    ("test-ff", f"run pytest {ARGS} --ff -x"),
    ("release", f"run pytest {ARGS}"),
    ("docs-check", "run python -m pytest -q tests/test_api_discoverability.py "
                   "tests/test_gh1455_no_cache_reducer.py::test_documented_hashless_cache_reads"),
])
def test_pytest_starts_outside_make(tmp_path, target, expected, preinclude):
    # Share the production variable definitions but execute ONLY the pytest
    # recipe in a dummy target. Poetry records its arguments instead of running.
    source = MAKEFILE.read_text().replace("\\\n", " ")
    rule = source.split(f"\n{target}:", 1)[1].split("\n\n", 1)[0]
    recipe, = (line for line in rule.splitlines()
               if line.startswith("\t") and "pytest" in line)
    if target == "release":
        assert rule.index(recipe) < rule.index("git tag -a")
    probe = tmp_path / "poetry"
    probe.write_text(
        '#!/bin/sh\nset -eu\nprintf "%s\\n" "$@" > args\n'
        + "".join(f'echo "${{{key}+{key}}}" >> inherited\n' for key in CONTROL)
        + 'printf "%s\\n" "$PYTHONPATH" "$LSMS_BUILD_WORKERS" "$LSMS_DATA_DIR" '
          '"$LSMS_NO_CACHE" > settings\n'
          'make -f child.mk > nested\nexit 17\n'
    )
    probe.chmod(0o700)
    (tmp_path / "child.mk").write_text("v := child\ncheck:\n\t@echo $(v)\n")
    # An inherited, readable MAKEFILES entry comes before this checkout's
    # Makefile in MAKEFILE_LIST. It must not supply the import root.
    if preinclude:
        (tmp_path / "local.mk").write_text("# site settings\n")
    env = {key: value for key, value in os.environ.items() if key not in CONTROL}
    env.update(PYTHONPATH="extra", LSMS_BUILD_WORKERS="1", LSMS_DATA_DIR="somewhere",
               LSMS_NO_CACHE="1", MAKEFILES="local.mk", GNUMAKEFLAGS="-r",
               MAKE_TERMOUT="tty", MAKE_TERMERR="tty")
    run = subprocess.run(
        ["make", "-f", str(MAKEFILE), "-f", "-", "probe", "v=parent",
         "POETRY=./poetry", f"PYTEST_ARGS={ARGS}"],
        input=f"probe:\n{recipe}\n", cwd=tmp_path, env=env,
        capture_output=True, text=True, timeout=10,
    )
    assert run.returncode != 0, "a failed pytest must stop Make before tagging"
    assert (tmp_path / "args").read_text().splitlines() == expected.split()
    assert (tmp_path / "settings").read_text().splitlines() == [
        f"{MAKEFILE.parent}:extra", "1", "somewhere", "1",
    ]
    # Flags/overrides change build selection (#1742, #1831). MAKELEVEL also
    # adds directory banners even to an otherwise ordinary child invocation.
    assert not (tmp_path / "inherited").read_text().strip()
    assert (tmp_path / "nested").read_text() == "child\n"
