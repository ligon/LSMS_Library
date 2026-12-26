"""GH #2300: a build key computed under a replaced reader ends with its test file."""
import os
import subprocess
import sys
from pathlib import Path

REPO = Path(__file__).resolve().parents[1]

CONFTEST = f'''
import importlib.util
spec = importlib.util.spec_from_file_location("repo_conftest", {str(REPO / "tests" / "conftest.py")!r})
repo = importlib.util.module_from_spec(spec)
spec.loader.exec_module(repo)
_build_keys_end_with_the_file = repo._build_keys_end_with_the_file
'''

#: The reader is replaced for the whole file, as in the files that caused #2300.
#: The key of what a country's module imports folds it.
FIRST = '''
import pytest
from lsms_library import _build_registry as registry, local_tools
from lsms_library.paths import countries_root

SCRIPT = (countries_root() / "Burkina_Faso" / "_" / "burkina_faso.py",)

@pytest.fixture(scope="module", autouse=True)
def replaced():
    real = registry.framework_imports_fingerprint(SCRIPT)
    registry.clear_caches()
    with pytest.MonkeyPatch.context() as patch:
        patch.setattr(local_tools, "get_dataframe", lambda *a, **k: None)
        yield real

def test_the_key_moves_under_the_replacement(replaced):
    assert registry.framework_imports_fingerprint(SCRIPT) != replaced
'''

SECOND = '''
from lsms_library import _build_registry as registry
from lsms_library.paths import countries_root

SCRIPT = (countries_root() / "Burkina_Faso" / "_" / "burkina_faso.py",)

def test_the_next_file_gets_the_real_key():
    kept = registry.framework_imports_fingerprint(SCRIPT)
    registry.clear_caches()
    assert kept == registry.framework_imports_fingerprint(SCRIPT)
'''


def test_a_file_leaves_no_wrong_build_key(tmp_path):
    for name, text in (("conftest", CONFTEST), ("test_a", FIRST), ("test_b", SECOND)):
        (tmp_path / f"{name}.py").write_text(text, encoding="utf-8")
    run = subprocess.run(
        [sys.executable, "-m", "pytest", "-q", "-p", "no:cacheprovider", "-c", os.devnull,
         "--rootdir", str(tmp_path), "test_a.py", "test_b.py"],
        cwd=tmp_path, capture_output=True, text=True, timeout=300,
        env={**os.environ, "PYTHONPATH": str(REPO), "LSMS_SKIP_AUTH": "1"})
    assert run.returncode == 0 and "2 passed" in run.stdout, run.stdout[-3000:] + run.stderr[-1000:]
