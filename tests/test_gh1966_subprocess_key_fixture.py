"""A test that compares a key it computes with one a child process computed
starts from fresh fingerprint memos (GH #1966, item 1).

``_build_registry`` memoizes fingerprints per process (``clear_caches``).  A test
earlier on the same xdist worker that patched a framework callable can leave a
memo that no fresh child shares, so a parent key and a child's key disagree
under load and agree in a serial run.  ``tests/conftest.py`` provides
``fresh_process_fingerprints`` for exactly that comparison; this test refuses a
new one without it.

The detector is static (``ast``), over ``tests/*.py``.  A test function or
fixture is *in scope* when, through the module's own helpers, it both

- launches a real child: ``subprocess.run`` / ``Popen`` / ``check_output`` /
  ``check_call`` / ``call``, or re-installs the real runner into the library
  (``monkeypatch.setattr(<mod>.subprocess, 'run', REAL_RUN)``), and
- computes a cache key in this process: ``_table_cache_hash``, ``_input_hash``
  or one of the ``_build_registry`` fingerprints.

A helper named ``child`` is the code a test file runs *in* its child, so it is
not followed.  Keys a library-spawned build compares inside the library are out
of the detector's reach (``tests/test_uganda_crop_condition.py`` clears the
memos by hand for that reason).

An in-scope function passes when it requests ``fresh_process_fingerprints``,
requests a module fixture that does, sits in a module with an autouse fixture
that does, or calls ``clear_caches`` itself.
"""
from __future__ import annotations

import ast
from pathlib import Path

import pytest

TESTS = Path(__file__).resolve().parent
FIXTURE = 'fresh_process_fingerprints'
KEY_CALLS = {'_table_cache_hash', '_input_hash', 'build_transforms_fingerprint',
             'framework_imports_fingerprint', 'explicit_build_dependency_fingerprint'}
LAUNCH_CALLS = {'run', 'Popen', 'check_output', 'check_call', 'call'}


def _is_fixture(fn):
    for d in fn.decorator_list:
        target = d.func if isinstance(d, ast.Call) else d
        if isinstance(target, ast.Attribute) and target.attr == 'fixture':
            return True
    return False


def _is_autouse(fn):
    for d in fn.decorator_list:
        if isinstance(d, ast.Call):
            for kw in d.keywords:
                if kw.arg == 'autouse' and isinstance(kw.value, ast.Constant) and kw.value.value:
                    return True
    return False


def _facts(fn):
    """(module names it calls, computes a key, launches a child, clears)."""
    calls, key, launch, clears = set(), False, False, False
    for node in ast.walk(fn):
        if not isinstance(node, ast.Call):
            continue
        f = node.func
        if isinstance(f, ast.Name):
            calls.add(f.id)
            key |= f.id in KEY_CALLS
            clears |= f.id == 'clear_caches'
        elif isinstance(f, ast.Attribute):
            key |= f.attr in KEY_CALLS
            clears |= f.attr == 'clear_caches'
            if f.attr in LAUNCH_CALLS and isinstance(f.value, ast.Name) and f.value.id == 'subprocess':
                launch = True
            if f.attr == 'setattr' and any(isinstance(a, ast.Name) and a.id.startswith('REAL_')
                                           for a in node.args):
                launch = True
            if isinstance(f.value, ast.Name):
                calls.add(f.value.id)
    return calls, key, launch, clears


def scan(path):
    """``[(name, lineno, ok)]`` for every in-scope test or fixture of *path*."""
    tree = ast.parse(path.read_text(encoding='utf-8'))
    funcs = {}
    for node in ast.walk(tree):
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
            funcs.setdefault(node.name, node)
    facts = {name: _facts(fn) for name, fn in funcs.items()}

    def closure(name, seen):
        if name in seen or name not in facts or name == 'child':
            return False, False
        seen.add(name)
        calls, key, launch, _ = facts[name]
        for c in calls:
            k, l = closure(c, seen)
            key, launch = key or k, launch or l
        return key, launch

    def args(fn):
        return [a.arg for a in fn.args.args + fn.args.kwonlyargs]

    requesting = {n for n, fn in funcs.items() if _is_fixture(fn) and FIXTURE in args(fn)}
    autouse = any(_is_autouse(fn) and FIXTURE in args(fn) for fn in funcs.values())
    out = []
    for name, fn in funcs.items():
        if not (name.startswith('test_') or _is_fixture(fn)):
            continue
        key, launch = closure(name, set())
        if not (key and launch):
            continue
        ok = (autouse or FIXTURE in args(fn) or bool(requesting & set(args(fn)))
              or facts[name][3])
        out.append((name, fn.lineno, ok))
    return out


def _all():
    found = {}
    for path in sorted(TESTS.glob('test_*.py')):
        for name, line, ok in scan(path):
            found[(path.name, name)] = (line, ok)
    return found


def test_the_detector_sees_the_known_comparisons():
    """A detector that finds nothing would pass the rule below vacuously."""
    found = _all()
    known = {
        ('test_gh1288_tanzania_plot_features_module.py',
         'test_actual_plot_features_uses_exact_declared_source'),
        ('test_gh1288_uganda_livestock_source_module.py',
         'test_public_uganda_livestock_executes_declared_country_module'),
        ('test_gh1288_shocks_leaf_generation.py', 'test_shocks_rebuild_after_same_size_helper_edit'),
        ('test_gh1288_native_original_contract.py',
         'test_current_computed_other_is_available_and_warm_reusable'),
        ('test_gh449_tanzania_geovariables_serving.py', 'test_public_cold_warm_tanzania_and_feature'),
    }
    assert known <= set(found), sorted(known - set(found))


def test_every_subprocess_key_comparison_starts_from_fresh_memos():
    missing = sorted(f'{f}:{line} {name}' for (f, name), (line, ok) in _all().items() if not ok)
    assert not missing, (
        f'compare a parent cache key with a child process only under `{FIXTURE}` '
        f'(tests/conftest.py, GH #1966): {missing}')


@pytest.mark.parametrize('source,expected', [
    # A parent key and a real child, no fixture: refused.
    ('import subprocess\n'
     'def test_x(tmp_path):\n'
     '    k = c._table_cache_hash("t", w)\n'
     '    subprocess.run(["make"])\n', [('test_x', False)]),
    # Through a module helper, with the fixture: accepted.
    ('import subprocess\n'
     'def launch():\n    subprocess.run(["x"])\n'
     'def keys(c):\n    return c[w]._input_hash("t")\n'
     'def test_y(fresh_process_fingerprints):\n    keys(c); launch()\n', [('test_y', True)]),
    # Keys computed only in the child: out of scope.
    ('import subprocess\n'
     'def child():\n    return c._table_cache_hash("t", w)\n'
     'def test_z():\n    subprocess.run(["python", __file__])\n', []),
    # The real runner re-installed into the library, through an autouse fixture.
    ('import pytest, subprocess\nREAL_RUN = subprocess.run\n'
     '@pytest.fixture(autouse=True)\n'
     'def fresh(fresh_process_fingerprints):\n    pass\n'
     'def test_w(monkeypatch):\n'
     '    monkeypatch.setattr(C.subprocess, "run", REAL_RUN)\n'
     '    c._table_cache_hash("t", w)\n', [('test_w', True)]),
])
def test_the_detector_on_synthetic_modules(tmp_path, source, expected):
    path = tmp_path / 'test_mod.py'
    path.write_text(source)
    assert [(n, ok) for n, _, ok in scan(path)] == expected
