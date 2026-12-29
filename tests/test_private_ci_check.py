"""Credentialed CI publishes no child output: fake payloads, real subprocesses."""
from __future__ import annotations

import importlib.util
import json
import os
from pathlib import Path
import signal
import stat
import subprocess
import sys

import pytest
import yaml


ROOT = Path(__file__).resolve().parents[1]
WRAPPER = ROOT / "scripts" / "private_ci_check.py"
SECRET = "FAKE_PRIVATE_ROW_42_COORD_12_345"


def _invoke(tmp_path, command, *, junit=None, stage="data-tests", pins=False, expect=None):
    temporary = tmp_path / "user temp with spaces"
    temporary.mkdir(exist_ok=True)
    env = os.environ.copy()
    env.update(TMPDIR=str(temporary), TMP=str(temporary), TEMP=str(temporary),
               PYTEST_DISABLE_PLUGIN_AUTOLOAD="1")
    env.pop("EXPECT", None)
    if expect is not None:
        env["EXPECT"] = expect
    argv = [sys.executable, str(WRAPPER), "--stage", stage]
    if junit is not None:
        argv += ["--junit", junit]
    if pins:
        argv += ["--public-pins"]
    result = subprocess.run(argv + ["--"] + command, cwd=tmp_path,
                            env=env, capture_output=True, text=True, timeout=60)
    assert SECRET not in result.stdout
    assert SECRET not in result.stderr
    assert result.stderr == ""
    assert list(temporary.iterdir()) == [], "private command output was not removed"
    return result


@pytest.mark.parametrize("status", [0, 1, 7, 42])
def test_child_streams_are_private_and_exit_status_is_preserved(tmp_path, status):
    code = ("import sys, logging, warnings; "
            f"print({SECRET!r}); print({SECRET!r}, file=sys.stderr); "
            f"logging.error({SECRET!r}); warnings.warn({SECRET!r}); "
            f"sys.exit({status})")
    result = _invoke(tmp_path, [sys.executable, "-c", code])
    assert result.returncode == status
    assert result.stdout == f"private-ci-check stage=data-tests exit={status}\n"


@pytest.mark.parametrize("statement", [
    f"assert False, {SECRET!r}",
    f"raise RuntimeError({SECRET!r})",
    f"raise ExceptionGroup({SECRET!r}, [ValueError({SECRET!r})])",
])
def test_uncaught_python_failures_never_publish_their_message(tmp_path, statement):
    result = _invoke(tmp_path, [sys.executable, "-c", statement])
    assert result.returncode == 1
    assert "Traceback" not in result.stdout


def test_startup_failure_does_not_publish_command_or_exception(tmp_path):
    result = _invoke(tmp_path, [str(tmp_path / SECRET)])
    assert result.returncode == 125
    assert result.stdout == "private-ci-check stage=data-tests exit=125\n"


@pytest.mark.parametrize("stage", [SECRET, "bad\nstage"])
def test_invalid_stage_is_not_an_output_channel(tmp_path, stage):
    result = _invoke(tmp_path, [sys.executable, "-c", "pass"], stage=stage)
    assert result.returncode == 125
    assert result.stdout == "private-ci-check stage=ci-check exit=125\n"


def test_arguments_with_spaces_and_shell_metacharacters_remain_literal(tmp_path):
    directory = tmp_path / "command directory with spaces"
    directory.mkdir()
    program = directory / "program with spaces.py"
    expected = ["a b", 'quote"inside', "$HOME; echo " + SECRET,
                "$(echo " + SECRET + ")", r"C:\path with spaces\file.txt", "a&b|c"]
    program.write_text("import json, sys\n"
                       f"assert sys.argv[1:] == {expected!r}\n"
                       f"print({SECRET!r})\n")
    result = _invoke(tmp_path, [sys.executable, str(program), *expected])
    assert result.returncode == 0


def test_private_directory_modes_and_xml_are_cleaned(tmp_path):
    # On Windows the hosted user's temp/profile ACL is the privacy boundary;
    # POSIX mode bits are checked only where they have that meaning.
    probe = tmp_path / "probe.json"
    code = ("import json, os, pathlib, stat, sys; p=pathlib.Path(sys.argv[1]); "
            "p.write_text('<testsuite><testcase/></testsuite>'); "
            "info={'directory': str(p.parent), 'mode':stat.S_IMODE(p.parent.stat().st_mode),"
            "'log_mode':stat.S_IMODE(os.fstat(1).st_mode)}; "
            f"pathlib.Path({str(probe)!r}).write_text(json.dumps(info)); print({SECRET!r})")
    result = _invoke(tmp_path, [sys.executable, "-c", code, "{junit}"], junit="result.xml")
    assert result.returncode == 0
    info = json.loads(probe.read_text())
    assert not Path(info["directory"]).exists()
    if os.name == "posix":
        assert info["mode"] == 0o700
        assert info["log_mode"] == 0o600


def _xml_command(xml, status):
    return [sys.executable, "-c",
            "import pathlib, sys; pathlib.Path(sys.argv[1]).write_text(sys.argv[2]); "
            f"print({SECRET!r}); sys.exit({status})", "{junit}", xml]


@pytest.mark.parametrize("status", [0, 3])
def test_junit_reports_only_outcome_counts_not_any_xml_payload(tmp_path, status):
    xml = (f'<testsuites name="{SECRET}" tests="{SECRET}"><testsuite>'
           f'<properties><property name="{SECRET}" value="{SECRET}"/></properties>'
           f'<testcase classname="{SECRET}" name="{SECRET}[{SECRET}]"/>'
           f'<testcase name="{SECRET}"><failure message="{SECRET}">{SECRET}</failure>'
           f'<system-out>{SECRET}</system-out><system-err>{SECRET}</system-err></testcase>'
           f'<testcase><error message="{SECRET}"/></testcase>'
           f'<testcase><skipped message="{SECRET}"/></testcase>'
           '</testsuite></testsuites>')
    result = _invoke(tmp_path, _xml_command(xml, status), junit="result.xml")
    assert result.returncode == status
    assert result.stdout == (f"private-ci-check stage=data-tests exit={status}\n"
                             "junit tests=4 passed=1 failures=1 errors=1 skipped=1\n")


@pytest.mark.parametrize("xml", [
    "", "<" + SECRET, f"<unexpected>{SECRET}</unexpected>",
    f'<!DOCTYPE testsuite [<!ENTITY secret "{SECRET}">]>'
    '<testsuite><testcase name="&secret;"/></testsuite>',
])
def test_malformed_or_unexpected_xml_does_not_change_child_status(tmp_path, xml):
    result = _invoke(tmp_path, _xml_command(xml, 7), junit="result.xml")
    assert result.returncode == 7
    assert result.stdout.endswith("junit unavailable\n")


def test_missing_junit_is_safe_and_preserves_success(tmp_path):
    result = _invoke(tmp_path, [sys.executable, "-c", f"print({SECRET!r})"],
                     junit="missing.xml")
    assert result.returncode == 0
    assert result.stdout.endswith("junit unavailable\n")


@pytest.mark.parametrize("filename", ["../" + SECRET, "..\\" + SECRET, ".", ".."])
def test_junit_path_cannot_escape_the_private_directory(tmp_path, filename):
    result = _invoke(tmp_path, [sys.executable, "-c", "raise AssertionError"],
                     junit=filename)
    assert result.returncode == 125


def test_junit_placeholder_without_output_path_is_refused(tmp_path):
    result = _invoke(tmp_path, [sys.executable, "-c", "pass", "{junit}"])
    assert result.returncode == 125


def test_posix_signal_failure_remains_a_failure(tmp_path):
    if os.name != "posix":
        return  # Windows exit-code behavior is exercised by ordinary status tests.
    result = _invoke(tmp_path, [sys.executable, "-c",
                              "import os, signal; os.kill(os.getpid(), signal.SIGTERM)"])
    assert result.returncode == 128 + signal.SIGTERM
    assert "exit=143" in result.stdout


_INSTAFAIL_MODES = [False]
if importlib.util.find_spec("pytest_instafail") is not None:
    _INSTAFAIL_MODES.append(True)


@pytest.mark.parametrize("instafail", _INSTAFAIL_MODES)
def test_real_pytest_failure_routes_and_warning_capture_remain_private(tmp_path, instafail):
    # Isolate this child from the repository's conftest and all project/data IO.
    config = tmp_path / "pytest.ini"
    config.write_text("[pytest]\n")
    source = f'''import logging, sys, warnings
import pytest
SECRET = {SECRET!r}
def test_assert():
    print(SECRET)
    print(SECRET, file=sys.stderr)
    logging.error(SECRET)
    warnings.warn(SECRET)
    assert False, SECRET
def test_exception():
    raise ValueError(SECRET)
@pytest.fixture
def setup_error():
    raise RuntimeError(SECRET)
def test_setup(setup_error):
    pass
@pytest.fixture
def teardown_error():
    yield
    raise RuntimeError(SECRET)
def test_teardown(teardown_error):
    pass
def test_skip():
    pytest.skip(SECRET)
def test_xfail():
    pytest.xfail(SECRET)
@pytest.mark.parametrize('value', [1], ids=[SECRET])
def test_parameter_id(value):
    assert False, SECRET
def test_warning_capture():
    with pytest.warns(UserWarning, match=SECRET):
        warnings.warn(SECRET)
'''
    test = tmp_path / "test_fake_private.py"
    test.write_text(source)
    command = [sys.executable, "-m", "pytest", "-c", str(config), str(test),
               "--tb=short", "--assert=plain", "--disable-warnings", "--junitxml={junit}"]
    if instafail:
        command += ["-p", "pytest_instafail", "--instafail"]
    result = _invoke(tmp_path, command, junit="results.xml")
    assert result.returncode == 1
    assert "failures=3 errors=2 skipped=2" in result.stdout
    assert result.stdout.count("\n") == 2


def test_pytest_collection_error_is_private(tmp_path):
    test = tmp_path / "test_collection.py"
    test.write_text(f"raise RuntimeError({SECRET!r})\n")
    config = tmp_path / "pytest.ini"
    config.write_text("[pytest]\n")
    result = _invoke(tmp_path, [sys.executable, "-m", "pytest", "-c", str(config),
                               str(test), "--junitxml={junit}"], junit="result.xml")
    assert result.returncode == 2
    assert "errors=1" in result.stdout


def test_real_pytest_success_keeps_warning_capture_and_success_status(tmp_path):
    test = tmp_path / "test_pass.py"
    test.write_text("import pytest, warnings\n"
                    "def test_warning_capture():\n"
                    f"    with pytest.warns(UserWarning, match={SECRET!r}):\n"
                    f"        warnings.warn({SECRET!r})\n")
    config = tmp_path / "pytest.ini"
    config.write_text("[pytest]\n")
    result = _invoke(tmp_path, [sys.executable, "-m", "pytest", "-c", str(config),
                               str(test), "--junitxml={junit}"], junit="result.xml")
    assert result.returncode == 0
    assert "tests=1 passed=1 failures=0 errors=0 skipped=0" in result.stdout


def test_workflow_wraps_each_credentialed_data_command_without_changing_coverage():
    jobs = yaml.safe_load((ROOT / ".github/workflows/ci.yml").read_text())["jobs"]
    steps = {step["name"]: step for step in jobs["data-tests"]["steps"] if "name" in step}
    build = steps["Build Uganda tables"]
    assert build["working-directory"] == "lsms_library/countries/Uganda/_"
    assert "private_ci_check.py" in build["run"]
    assert "--stage data-prebuild -- poetry run make -j2" in build["run"]
    full = steps["Run full test suite"]["run"]
    assert "private_ci_check.py --stage data-tests --junit results.xml --" in full
    assert "poetry run pytest --tb=short --assert=plain --disable-warnings" in full
    assert "--timeout=600 --timeout-method=thread --durations=25" in full
    assert "--junitxml={junit}" in full
    windows = next(step for step in jobs["windows-script-build"]["steps"]
                   if step.get("name") == "Cold-build and compare with Linux")
    assert windows["shell"] == "cmd /C CALL {0}"
    assert 'python "%GITHUB_WORKSPACE%\\scripts\\private_ci_check.py"' in windows["run"]
    assert windows["run"].split()[-3:] == [
        "--stage", "windows-script-build", _PRIVATE_FLAG,
    ]
    assert "EXPECT" not in windows["env"]


def test_private_pins_is_used_once_on_the_windows_build_check_step():
    """Keep the fixed-child mode in the one native Windows comparison step."""
    uses = []
    for workflow in (".github/workflows/ci.yml", ".github/workflows/pr-data-validation.yml"):
        jobs = yaml.safe_load((ROOT / workflow).read_text())["jobs"]
        for job_name, job in jobs.items():
            for step in job.get("steps", []):
                words = str(step.get("run", "")).split()
                assert "--public-pins" not in words
                uses += [(workflow, job_name, step.get("name"), words)] * words.count(_PRIVATE_FLAG)
    assert len(uses) == 1, uses
    workflow, job_name, name, words = uses[0]
    assert (workflow, job_name, name) == (
        ".github/workflows/ci.yml", "windows-script-build", "Cold-build and compare with Linux")
    assert "--" not in words and words[-1] == _PRIVATE_FLAG
    assert words[0] == "python" and words[1].endswith('\\scripts\\private_ci_check.py"')
    assert words[words.index("--stage") + 1] == "windows-script-build"


# GH #1716: a stale pin must be diagnosable from the public log, which before
# showed only `exit=1`.  The pin line adds the child's decimal row count and a
# match/mismatch verdict on its digest, never the digest itself: the digest is
# additive (a sum of row hashes under pandas' public key), so actual minus the
# public expected digest is the hash-sum of the changed rows (red team F1).
def _wrapper_module():
    spec = importlib.util.spec_from_file_location("private_ci_check_under_test", WRAPPER)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def _expected_pins(text):
    return _wrapper_module()._expected_pins(text)


PIN_EXPECT = "Uganda:shocks=14459:aac42079f006,Uganda:assets=116808:9202ed542a14"


def _result_child(lines, status=0):
    """A child that writes SECRET noise around the given stdout lines."""
    code = ("import sys, warnings; "
            f"print({SECRET!r}); warnings.warn({SECRET!r}); "
            f"sys.stdout.write({''.join(lines)!r}); print({SECRET!r}, file=sys.stderr); "
            f"sys.exit({status})")
    return [sys.executable, "-c", code]


def _result_line(spec, rows, digest, end="\n"):
    return f"RESULT {spec} rows={rows} cols=10 waves=8 digest={digest} (51s){end}"


@pytest.mark.parametrize("end", ["\n", "\r\n"])
def test_pins_publish_actual_rows_and_a_digest_verdict(tmp_path, end):
    lines = [_result_line("Uganda:shocks", 14459, "aac42079f006", end),
             _result_line("Uganda:assets", 116810, "0123456789ab", end)]
    result = _invoke(tmp_path, _result_child(lines, 1), stage="windows-script-build",
                     pins=True, expect=PIN_EXPECT)
    assert result.returncode == 1
    assert result.stdout == (
        "private-ci-check stage=windows-script-build exit=1\n"
        "pin Uganda:shocks expected rows=14459 digest=aac42079f006 "
        "actual rows=14459 digest match\n"
        "pin Uganda:assets expected rows=116808 digest=9202ed542a14 "
        "actual rows=116810 digest mismatch\n")


@pytest.mark.parametrize("actual_rows", [14459, 14460])
def test_actual_digest_is_never_published(tmp_path, actual_rows):
    """Red team F1: only the public expected digest may appear, never the child's."""
    actual = "0123456789ab"
    lines = [_result_line("Uganda:shocks", actual_rows, actual)]
    result = _invoke(tmp_path, _result_child(lines, 1), stage="windows-script-build",
                     pins=True, expect="Uganda:shocks=14459:aac42079f006")
    assert actual not in result.stdout
    assert result.stdout.endswith(f"actual rows={actual_rows} digest mismatch\n")
    # The digest is reduced to a verdict before it leaves the parser.
    log = tmp_path / "result.log"
    log.write_text("".join(lines), encoding="ascii")
    (spec, want, verdict), = _wrapper_module()._pin_results(log, "Uganda:shocks=14459:aac42079f006")
    assert verdict == (actual_rows, False) and actual not in repr(verdict)


@pytest.mark.parametrize("lines", [
    [],  # the build raised before printing RESULT
    [_result_line("Uganda:shocks", 14459, "aac42079f006")] * 2,  # ambiguous
    [_result_line("Uganda:shocks", 14459, "aac42079f006").rstrip("\n")],  # unterminated
    [_result_line("Uganda:shocks", 14459, SECRET)],
    [_result_line("Uganda:shocks", SECRET, "aac42079f006")],
    [_result_line("Uganda:shocks", 14459, "aac42079f006").replace("(51s)", SECRET)],
    [SECRET + _result_line("Uganda:shocks", 14459, "aac42079f006")],
    ["RESULT Uganda:shocks rows=14459 digest=aac42079f006\n"],
    [_result_line("Uganda:shocks", 14459, "AAC42079F006")],
    [_result_line("Uganda:shocks", "1" * 10, "aac42079f006")],
    ["x" * 5000 + _result_line("Uganda:shocks", 14459, "aac42079f006")],
    [_result_line("Uganda:shocksé", 14459, "aac42079f006")],
])
def test_pins_without_one_well_formed_result_are_unavailable(tmp_path, lines):
    result = _invoke(tmp_path, _result_child(lines, 1), stage="windows-script-build",
                     pins=True, expect="Uganda:shocks=14459:aac42079f006")
    assert result.returncode == 1
    assert result.stdout == (
        "private-ci-check stage=windows-script-build exit=1\n"
        "pin Uganda:shocks expected rows=14459 digest=aac42079f006 actual unavailable\n")


def test_pins_report_only_tables_named_in_expect(tmp_path):
    lines = [_result_line("Uganda:secret_table", 1, "aac42079f006"),
             _result_line("Uganda:shocks", 14459, "aac42079f006")]
    result = _invoke(tmp_path, _result_child(lines), stage="windows-script-build",
                     pins=True, expect="Uganda:shocks=14459:aac42079f006")
    assert result.returncode == 0
    assert "secret_table" not in result.stdout
    assert result.stdout.endswith("actual rows=14459 digest match\n")


@pytest.mark.parametrize("expect", [
    None, "", SECRET, "Uganda:shocks=14459", "Uganda:shocks=14459:aac42079f00",
    "Uganda:shocks=14459:aac42079f006,", "Uganda:shocks=x:aac42079f006",
    "Uganda shocks=14459:aac42079f006", "Uganda:shocks=14459:aac42079f006\n" + SECRET,
    "Uganda:shocks=14459:aac42079f006,Uganda:shocks=14459:aac42079f006",
    ",".join(f"Uganda:t{chr(97 + k)}=1:aac42079f006" for k in range(17)),
])
def test_unusable_expect_publishes_no_pin_values(tmp_path, expect):
    lines = [_result_line("Uganda:shocks", 14459, "aac42079f006")]
    result = _invoke(tmp_path, _result_child(lines, 3), stage="windows-script-build",
                     pins=True, expect=expect)
    assert result.returncode == 3
    assert result.stdout == ("private-ci-check stage=windows-script-build exit=3\n"
                             "pin unavailable\n")


def test_pins_are_refused_outside_the_windows_script_build(tmp_path):
    result = _invoke(tmp_path, _result_child([]), stage="data-tests", pins=True,
                     expect=PIN_EXPECT)
    assert result.returncode == 125
    assert result.stdout == "private-ci-check stage=data-tests exit=125\n"


def test_pins_follow_a_startup_failure_without_values(tmp_path):
    result = _invoke(tmp_path, [str(tmp_path / SECRET)], stage="windows-script-build",
                     pins=True, expect=PIN_EXPECT)
    assert result.returncode == 125
    assert result.stdout == ("private-ci-check stage=windows-script-build exit=125\n"
                             "pin unavailable\n")


def test_pin_parser_matches_the_build_check_result_format():
    """The wrapper parses exactly what windows_build_check.py prints."""
    source = (ROOT / "scripts" / "windows_build_check.py").read_text(encoding="utf-8")
    assert ('print(f"RESULT {spec} rows={len(df)} cols={df.shape[1]} waves={len(waves)} '
            'digest={digest:012x} ({time.time()-t0:.0f}s)")') in source
    assert 'rows, digest = want.split(":")' in source
    pattern = _wrapper_module()._PIN_RESULT
    assert pattern.fullmatch("RESULT Uganda:shocks rows=14459 cols=10 waves=8 "
                             "digest=aac42079f006 (51s)")


def test_windows_smoke_executes_private_wrapper_tests():
    jobs = yaml.safe_load((ROOT / ".github/workflows/ci.yml").read_text())["jobs"]
    execution = next(step for step in jobs["windows-smoke"]["steps"]
                     if step.get("name") == "Run portability + config tests")
    assert "--collect-only" not in execution["run"].split()
    assert "tests/test_private_ci_check.py" in execution["run"].split()


_PRIVATE_FLAG = "--private-uganda-windows-pins"
_PRIVATE_ENV = "LSMS_UGANDA_WINDOWS_V3"
_PRIVATE_TEST_ASSETS = "301fedcab789"  # Invented and unrelated to any data.
_PRIVATE_TEST_OTHER = "702fedcab789"
_PRIVATE_TEST_SHOCKS = "b06bbcfe1044"
_PRIVATE_TEST_REFERENCE = f"2425:{_PRIVATE_TEST_SHOCKS}:{_PRIVATE_TEST_ASSETS}"
_PRIVATE_SHOCK_LINE = "PRIVATE_RESULT Uganda:shocks rows=14557 digest_match=true\n"
_PRIVATE_ASSET_LINE = "PRIVATE_RESULT Uganda:assets rows=116808 digest_match=true\n"


def _invoke_private_windows(tmp_path, *, mode="wrapper", child_text=None,
                            reference=_PRIVATE_TEST_REFERENCE, code=0, extra=(), env_add=None):
    """Synthetic subprocess run: no private reference or fixture text in argv."""
    temporary = tmp_path / "user temp with spaces"
    temporary.mkdir(exist_ok=True)
    env = dict(os.environ, TMPDIR=str(temporary), TMP=str(temporary), TEMP=str(temporary),
               PYTHONPATH="", PYTHONNOUSERSITE="1", EXPECT=PIN_EXPECT,
               INVENTED_EXIT=str(code), INVENTED_PAYLOAD=SECRET)
    env.pop(_PRIVATE_ENV, None)
    # A stale checkout's prior variable cannot supply either private value.
    env["LSMS_UGANDA_ASSETS_WINDOWS_V2"] = _PRIVATE_TEST_OTHER
    if reference is not None:
        env[_PRIVATE_ENV] = reference
    if env_add:
        env.update(env_add)
    wrapper = WRAPPER
    if child_text is not None:
        fake = tmp_path / "synthetic checkout"
        fake.mkdir()
        wrapper = fake / WRAPPER.name
        wrapper.write_bytes(WRAPPER.read_bytes())
        (fake / "windows_build_check.py").write_text(
            """import os, pathlib, sys
assert sys.argv[1:] == ["--private-uganda-windows-pins", "Uganda:shocks", "Uganda:assets"]
assert "EXPECT" not in os.environ
assert os.environ["LSMS_UGANDA_WINDOWS_V3"] not in " ".join(sys.argv)
pathlib.Path("child-launched").touch()
print(os.environ["INVENTED_PAYLOAD"], file=sys.stderr, flush=True)
# The fixture already specifies LF or CRLF. Do not translate it again on Windows.
sys.stdout.buffer.write(os.environ["INVENTED_RESULT_TEXT"].encode("utf-8"))
sys.exit(int(os.environ["INVENTED_EXIT"]))
""", encoding="ascii")
        env["INVENTED_RESULT_TEXT"] = child_text
    if mode == "wrapper":
        args = [str(wrapper), "--stage", "windows-script-build", _PRIVATE_FLAG, *extra]
    else:
        args = [str(wrapper.with_name("windows_build_check.py")), _PRIVATE_FLAG,
                "Uganda:shocks", "Uganda:assets", *extra]
    result = subprocess.run([sys.executable, *args], cwd=tmp_path, env=env,
                            capture_output=True, text=True, timeout=60)
    private = (_PRIVATE_TEST_REFERENCE, _PRIVATE_TEST_SHOCKS, _PRIVATE_TEST_ASSETS,
               _PRIVATE_TEST_OTHER, SECRET)
    assert all(token not in str(args) for token in private)
    assert all(token not in result.stdout and token not in result.stderr
               for token in private)
    assert not list(temporary.iterdir()), "private Windows mode retained a temp file"
    return result


@pytest.mark.parametrize("reference", [None, "", "xyz", _PRIVATE_TEST_REFERENCE.upper(),
                                     _PRIVATE_TEST_REFERENCE + "\n", "9202ed542a14"],
                         ids=["absent", "empty", "malformed", "uppercase", "newline", "old-generation"])
def test_private_windows_reference_refuses_before_child(tmp_path, reference):
    result = _invoke_private_windows(tmp_path, child_text="", reference=reference)
    assert result.returncode == 125
    assert not (tmp_path / "child-launched").exists()
    assert result.stdout.splitlines() == [
        "private-ci-check stage=windows-script-build exit=125", "private pin unavailable"]
    assert result.stderr == ""


@pytest.mark.parametrize("reference", [
    _PRIVATE_TEST_ASSETS, "2425:" + _PRIVATE_TEST_ASSETS,
    _PRIVATE_TEST_REFERENCE.replace("2425:", "2424:"),
    _PRIVATE_TEST_REFERENCE + ":extra",
    f"2425:{_PRIVATE_TEST_SHOCKS}:{_PRIVATE_TEST_SHOCKS}",
    f"2425:{_PRIVATE_TEST_ASSETS}:bad",
    f"2425:bad:{_PRIVATE_TEST_SHOCKS}",
], ids=["single", "partial", "old-panel", "trailing", "repeated", "bad-assets", "bad-shocks"])
def test_private_windows_requires_a_complete_panel_pair(tmp_path, reference):
    result = _invoke_private_windows(tmp_path, child_text="", reference=reference)
    assert result.returncode == 125
    assert not (tmp_path / "child-launched").exists()


def test_private_windows_flag_owns_its_child(tmp_path):
    result = _invoke_private_windows(tmp_path, child_text="", extra=("--", "not-a-child"))
    assert result.returncode == 125
    assert not (tmp_path / "child-launched").exists()


@pytest.mark.parametrize("suffix", ["", "\r"], ids=["lf", "windows-crlf"])
def test_private_windows_success_publishes_only_two_count_and_verdict_lines(tmp_path, suffix):
    records = (_PRIVATE_SHOCK_LINE + _PRIVATE_ASSET_LINE).replace("\n", suffix + "\n")
    result = _invoke_private_windows(tmp_path, child_text=records)
    assert result.returncode == 0
    assert result.stderr == ""
    assert result.stdout.splitlines() == [
        "private-ci-check stage=windows-script-build exit=0",
        "private pin Uganda:shocks expected rows=14557 actual rows=14557 rows_match=true digest_match=true",
        "private pin Uganda:assets expected rows=116808 actual rows=116808 rows_match=true digest_match=true",
    ]


@pytest.mark.parametrize("records", [
    _PRIVATE_SHOCK_LINE,
    _PRIVATE_SHOCK_LINE + _PRIVATE_ASSET_LINE + _PRIVATE_ASSET_LINE,
    _PRIVATE_SHOCK_LINE + _PRIVATE_ASSET_LINE.replace("true", "not-boolean"),
    _PRIVATE_SHOCK_LINE + _PRIVATE_ASSET_LINE.replace("true", "false"),
    _PRIVATE_SHOCK_LINE.replace("true", "false") + _PRIVATE_ASSET_LINE,
    _PRIVATE_SHOCK_LINE + _PRIVATE_ASSET_LINE.replace("116808", "116809"),
    _PRIVATE_SHOCK_LINE + _PRIVATE_ASSET_LINE + _PRIVATE_ASSET_LINE.replace("true", "maybe"),
    _PRIVATE_SHOCK_LINE + _PRIVATE_ASSET_LINE.rstrip("\n"),
    _PRIVATE_SHOCK_LINE + _PRIVATE_ASSET_LINE + _PRIVATE_ASSET_LINE.replace("assets", "other"),
    _PRIVATE_SHOCK_LINE + "noise" * 1000 + _PRIVATE_ASSET_LINE,
], ids=["missing", "duplicate", "malformed", "asset-digest", "shocks-digest", "row-count",
        "malformed-plus-good", "unterminated", "foreign-spec", "overlong-noise"])
def test_private_windows_fail_closed_despite_zero_worker_status(tmp_path, records):
    result = _invoke_private_windows(tmp_path, child_text=records)
    assert result.returncode == 1
    assert result.stderr == ""
    assert len(result.stdout.splitlines()) == 3


def test_private_windows_preserves_nonzero_despite_two_matches(tmp_path):
    result = _invoke_private_windows(
        tmp_path, child_text=_PRIVATE_SHOCK_LINE + _PRIVATE_ASSET_LINE, code=37)
    assert result.returncode == 37
    assert result.stdout.count("rows_match=true digest_match=true") == 2
    assert result.stderr == ""


def _private_worker_stub(tmp_path):
    """Import-path fixtures for the real script, not a second comparison."""
    stubs = tmp_path / "stubs"
    package = stubs / "lsms_library"
    package.mkdir(parents=True)
    (package / "paths.py").write_text(
        "def countries_root(): return None\ndef data_root(): return None\n", encoding="ascii")
    (package / "__init__.py").write_text(
        """import os
from pathlib import Path

Path("library-imported").touch()
assert "LSMS_UGANDA_WINDOWS_V3" not in os.environ and "EXPECT" not in os.environ
assert "LSMS_UGANDA_ASSETS_WINDOWS_V2" not in os.environ

class Frame:
    columns = ["invented"]
    shape = (0, 1)

    def __init__(self, role):
        self.role = role
        self.index = self

    def __len__(self):
        return int(os.environ[f"INVENTED_{self.role}_ROWS"])

    def get_level_values(self, key):
        assert key == "t"
        return self

    def unique(self):
        return ["generated"]

    def reset_index(self, **kw):
        return self

    def __getitem__(self, columns):
        assert columns == ["invented"]
        return self

    def sort_values(self, columns, *, kind):
        assert columns == ["invented"] and kind == "mergesort"
        return self

    def astype(self, what):
        assert what is str
        return self

class Country:
    def __init__(self, country):
        assert country == "Uganda"

    def shocks(self):
        return Frame("SHOCKS")

    def assets(self):
        return Frame("ASSETS")
""", encoding="ascii")
    (stubs / "pandas.py").write_text(
        """import os

class Hash:
    def __init__(self, role):
        self.role = role

    def sum(self):
        return int(os.environ[f"INVENTED_{self.role}_DIGEST"], 16)

class util:
    @staticmethod
    def hash_pandas_object(frame, *, index):
        assert index is False
        return Hash(frame.role)
""", encoding="ascii")
    return dict(PYTHONPATH=str(stubs), PATH="", REQUIRE_CONDA_TOOLS="0", REQUIRE_INSTALLED_LIBRARY="0",
                INVENTED_SHOCKS_ROWS="14557", INVENTED_ASSETS_ROWS="116808",
                INVENTED_SHOCKS_DIGEST=_PRIVATE_TEST_SHOCKS,
                INVENTED_ASSETS_DIGEST=_PRIVATE_TEST_ASSETS)


@pytest.mark.parametrize("changed,status", [
    ({}, 0),
    ({"INVENTED_ASSETS_DIGEST": _PRIVATE_TEST_OTHER}, 1),
    ({"INVENTED_ASSETS_ROWS": "116809"}, 1),
    ({"INVENTED_SHOCKS_DIGEST": _PRIVATE_TEST_OTHER}, 1),
    ({"INVENTED_SHOCKS_ROWS": "14558"}, 1),
    # The superseded GH #1917 comparator (14,547 rows, 12 columns) refuses.
    ({"INVENTED_SHOCKS_ROWS": "14547", "INVENTED_SHOCKS_DIGEST": "0be66a3b9f14"}, 1),
], ids=["both-match", "asset-digest", "asset-count", "old-shocks-digest", "shocks-count",
        "old-1917-comparator"])
def test_real_windows_script_private_full_pair(tmp_path, changed, status):
    env = _private_worker_stub(tmp_path)
    env.update(changed)
    result = _invoke_private_windows(tmp_path, env_add=env)
    assert result.returncode == status
    assert (tmp_path / "library-imported").exists()
    reports = result.stdout.splitlines()[1:]
    assert len(reports) == 2
    assert all("unavailable" not in line for line in reports)
    assert sum("=false" in line for line in reports) == bool(status)
    assert result.stderr == ""


@pytest.mark.parametrize("reference,extra", [
    (None, ()),
    (_PRIVATE_TEST_REFERENCE, ("Uganda:other",)),
], ids=["absent-reference", "unexpected-target"])
def test_real_windows_child_also_preflights_before_library_import(tmp_path, reference, extra):
    result = _invoke_private_windows(tmp_path, mode="child",
                                     env_add=_private_worker_stub(tmp_path),
                                     reference=reference, extra=extra)
    assert result.returncode == 125
    assert result.stdout == result.stderr == ""
    assert not (tmp_path / "library-imported").exists()


def test_private_windows_compares_both_private_references_with_fixed_counts():
    wrapper = _wrapper_module()
    new = wrapper._private_windows_expect({_PRIVATE_ENV: _PRIVATE_TEST_REFERENCE, "EXPECT": "bad"})
    assert new == {
        "Uganda:shocks": (14557, _PRIVATE_TEST_SHOCKS),
        "Uganda:assets": (116808, _PRIVATE_TEST_ASSETS),
    }
    old_shocks = f"2425:{wrapper._OLD_SHOCKS_REFERENCE}:{_PRIVATE_TEST_ASSETS}"
    old_assets = f"2425:{_PRIVATE_TEST_SHOCKS}:{wrapper._OLD_ASSETS_REFERENCE}"
    for stale in (old_shocks, old_assets):
        assert wrapper._private_windows_expect({_PRIVATE_ENV: stale}) is None


def test_private_windows_order_is_shocks_then_assets(tmp_path):
    swapped = f"2425:{_PRIVATE_TEST_ASSETS}:{_PRIVATE_TEST_SHOCKS}"
    result = _invoke_private_windows(tmp_path, reference=swapped,
                                     env_add=_private_worker_stub(tmp_path))
    assert result.returncode == 1
    assert result.stdout.count("rows_match=true digest_match=false") == 2


def test_private_windows_stream_limit_discards_records_and_drains(monkeypatch):
    import io

    wrapper = _wrapper_module()
    monkeypatch.setattr(wrapper, "_MAX_PIN_LOG_BYTES", 150)
    stream = io.BytesIO((_PRIVATE_SHOCK_LINE + _PRIVATE_ASSET_LINE + ("a" * 4096)).encode("ascii"))
    assert wrapper._private_windows_results(stream) == {}
    assert stream.read(1) == b""


@pytest.mark.parametrize("flags", [
    ("--stage", "data-tests", _PRIVATE_FLAG),
    ("--stage", "windows-script-build", _PRIVATE_FLAG, "--junit", "test.xml"),
    ("--stage", "windows-script-build", _PRIVATE_FLAG, "--public-pins"),
], ids=["wrong-stage", "junit", "public"])
def test_private_windows_scope_excludes_nonprivate_reporting(capsys, flags):
    assert _wrapper_module().main(list(flags)) == 125
    assert "Uganda:" not in capsys.readouterr().out



def test_real_windows_private_child_emits_only_digest_free_protocol(tmp_path):
    result = _invoke_private_windows(tmp_path, mode="child", env_add=_private_worker_stub(tmp_path))
    assert result.returncode == 0
    assert result.stdout == _PRIVATE_SHOCK_LINE + _PRIVATE_ASSET_LINE
    assert result.stderr == ""
