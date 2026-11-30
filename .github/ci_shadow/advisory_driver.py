"""Private, two-phase proof runner. Never emit child output or private identifiers."""
import json
import os
from pathlib import Path
import re
import signal
import subprocess
import sys
import time

from compare_private_outcomes import reconcile
from guarded_shadow import checked_dir, known_overlap, outcome_ids, plan, read_private, write_private

HERE = Path(__file__).resolve().parent
OID = re.compile(r"[0-9a-f]{40}")
BUILD_CWD = Path("lsms_library/countries/Uganda/_")
PYTEST = (
    "-m", "pytest", "-p", "lsms_ci_shadow_select", "--tb=short", "--assert=plain",
    "--disable-warnings", "--timeout=600", "--timeout-method=thread",
)
INFORMATIONAL = {"full", "ordinary", "native", "overlap", "reviewed_overlap_nodes"}


class Refused(Exception):
    pass


class Trial:
    def __init__(self, checkout, scratch, commit, tree):
        self.root = Path(checkout).resolve(strict=True)
        self.private = checked_dir(Path(scratch).absolute())
        self.commit, self.tree = commit, tree
        self.bin = str(Path(sys.executable).absolute().parent)
        self.verify()

    def git(self, *args):
        return subprocess.check_output(
            ["/usr/bin/git", "-c", "core.fsmonitor=false", "-C", str(self.root), *args],
            env={"PATH": "/usr/bin:/bin", "LANG": "C", "GIT_OPTIONAL_LOCKS": "0"},
            stdin=subprocess.DEVNULL, stderr=subprocess.DEVNULL, timeout=30, text=True).strip()

    def verify(self):
        if not (OID.fullmatch(self.commit) and OID.fullmatch(self.tree)):
            raise Refused("invalid-pin")
        exact = self.git("rev-parse", "HEAD", "HEAD^{tree}").splitlines()
        if (exact != [self.commit, self.tree] or self.git("status", "--porcelain", "--untracked-files=no")
                or (self.root / "lsms_library/countries/.dvc/s3_creds").exists()):
            raise Refused("checkout-mismatch")

    def prepare_lane(self, name, credential=False):
        lane = self.private / name
        lane.mkdir(mode=0o700)
        home = lane / "home"
        home.mkdir(mode=0o700)
        subdirs = {"home":home,
                   "data":home / ".local/share/lsms_library",
                   "config":home / ".config/lsms_library",
                   "tmp":lane / "tmp"}
        for k in ("data", "config", "tmp"):
            subdirs[k].mkdir(mode=0o700, parents=True)
        # The stock protected run uses these default locations. A cold-probe
        # test that only probes the default home L1 path now reuses this lane's
        # own private L1 instead of refetching outside its usual baseline.
        env = {
            "HOME": str(subdirs["home"]), "TMPDIR": str(subdirs["tmp"]),
            "LSMS_SHADOW_EXPECT_DATA": str(subdirs["data"]),
            "PATH": f"{self.bin}:/usr/local/bin:/usr/bin:/bin", "LANG": "C.UTF-8",
            "PYTHONPATH": f"{self.root}:{HERE}", "PYTHONNOUSERSITE": "1", "PYTHONDONTWRITEBYTECODE": "1",
            "OPENBLAS_NUM_THREADS": "1", "OMP_NUM_THREADS": "1", "MKL_NUM_THREADS": "1",
            "LSMS_BUILD_WORKERS": "1", "AWS_EC2_METADATA_DISABLED": "true",
            "LSMS_SHADOW_CREDENTIAL_GATE": "native" if credential else "absent",
        }
        if credential:
            keys = [os.environ.get(k, "") for k in ("AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY")]
            if not all(k and "\n" not in k and "\r" not in k for k in keys):
                raise Refused("native-credential-shape")
            f = subdirs["config"] / "s3_creds"
            fd = os.open(f, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o600)
            with os.fdopen(fd, "w") as out:
                out.write(f"[default]\naws_access_key_id = {keys[0]}\naws_secret_access_key = {keys[1]}\n")
        else:
            if any(os.environ.get(k) for k in ("AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY", "LSMS_S3_CREDS")):
                raise Refused("ordinary-parent-has-credential")
            env["LSMS_SKIP_AUTH"] = "1"
        return lane, env

    def run(self, lane, step, args, env, seconds, cwd=None):
        path = lane / (step + ".log")
        fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o600)
        start = time.monotonic()
        rc = 1
        deadline = start + seconds
        progress = env.get("LSMS_SHADOW_PROGRESS")
        with os.fdopen(fd, "wb") as log:
            try:
                with subprocess.Popen(list(args), env=env, cwd=cwd or self.root,
                                      stdin=subprocess.DEVNULL, stdout=log, stderr=log,
                                      start_new_session=True) as proc:
                    while True:
                        remain = deadline - time.monotonic()
                        if remain <= 0:
                            try:
                                os.killpg(proc.pid, signal.SIGKILL)
                            except ProcessLookupError:
                                pass
                            proc.wait()
                            print(json.dumps({"stage": step, "deadline_reached": True}), flush=True)
                            break
                        try:
                            rc = proc.wait(timeout=min(120, remain))
                            break
                        except subprocess.TimeoutExpired:
                            if progress:
                                try:
                                    snapshot = read_private(progress)
                                    fields = {"reported", "terminal", "expected", "verified_collections"}
                                    if (isinstance(snapshot, dict) and set(snapshot)==fields
                                            and all(type(v) is int and 0<=v<=100000 for v in snapshot.values())
                                            and snapshot["terminal"]<=snapshot["reported"]<=snapshot["expected"]):
                                        print(json.dumps({"stage":step,"progress":snapshot,
                                              "elapsed_seconds":round(time.monotonic()-start,3)}), flush=True)
                                except (OSError, ValueError, TypeError):
                                    pass
            except OSError:
                pass
        print(json.dumps({"stage": step, "elapsed_seconds": round(time.monotonic() - start, 3),
                          "success": rc == 0}), flush=True)
        if rc:
            raise Refused("stage-failed")

    def gate(self, lane, env):
        self.run(lane, "credential-gate", (sys.executable, "-c",
            "from pathlib import Path; from guarded_shadow import assert_repo_gate; "
            "import os; assert_repo_gate(Path.cwd(),os.environ['LSMS_SHADOW_CREDENTIAL_GATE']=='native'); "
            "import lsms_library as ll; assert Path(ll.__file__).resolve().is_relative_to(Path.cwd()); "
            "from lsms_library.paths import data_root; "
            "assert data_root().resolve() == Path(os.environ['LSMS_SHADOW_EXPECT_DATA']).resolve()"), env, 60)

    def collect(self, lane, env, mode):
        snapshot = lane / "collected.json"
        self.run(lane, mode + "-collection", (sys.executable, *PYTEST, "--collect-only"),
                 dict(env, LSMS_SHADOW_MODE=mode, LSMS_SHADOW_SNAPSHOT=str(snapshot)), 600)
        return read_private(snapshot)

    def pytest(self, lane, env, mode, ids):
        expected = lane / "expected.json"
        write_private(expected, sorted(ids))
        totals = lane / "totals.json"
        record = lane / "outcomes.json"
        self.run(lane, mode + "-pytest", (sys.executable, *PYTEST, "-p", "lsms_ci_shadow_runtime",
                 "-n", "2", "--dist=loadfile"), dict(env, LSMS_SHADOW_MODE=mode,
                 LSMS_SHADOW_SELECTION=str(expected), LSMS_SHADOW_EXPECTED=str(expected),
                 LSMS_SHADOW_RECEIPT=str(totals), LSMS_SHADOW_DETAIL=str(record),
                 LSMS_SHADOW_PROGRESS=str(lane / "test-progress.json")), 105 * 60)
        admitted = read_private(record)
        terminal = outcome_ids(admitted)
        if set(terminal) != set(ids):
            raise Refused("terminal-identity-mismatch")
        self.verify()
        return admitted, terminal

    def ordinary(self):
        lane, env = self.prepare_lane("ordinary")
        self.gate(lane, env)
        ids = self.collect(lane, env, "ordinary")
        self.pytest(lane, env, "ordinary", ids)

    def native_prepare(self, name):
        lane, env = self.prepare_lane(name, credential=True)
        self.gate(lane, env)
        self.run(lane, name + "-uganda-make", ("make", "-j2"), env, 30 * 60, self.root / BUILD_CWD)
        self.run(lane, name + "-uganda-finalize", (sys.executable, "-c",
                 "import lsms_library as ll; ll.Country('Uganda').shocks()"),
                 env, 15 * 60, self.root / BUILD_CWD)
        self.run(lane, name + "-warm-prebuild", (sys.executable, HERE / "prepare_warm_cells.py", "dates"),
                 env, 35 * 60)
        self.run(lane, name + "-warm-hit", (sys.executable, HERE / "attest_warm_dates.py"),
                 env, 10 * 60)
        self.verify()
        return lane, env

    def inputs_for_native(self, whole, ordinary):
        filters = json.loads((HERE / "overlap-rules.json").read_text())
        selected, overlap, totals = plan(whole, ordinary, filters["preserve"])
        witnesses = known_overlap(set(whole), filters["must_pass_warm"])
        if len(witnesses) != 3 or not witnesses <= overlap:
            raise Refused("warm-witness-not-preserved")
        print(json.dumps(totals, sort_keys=True), flush=True)
        return selected, overlap, witnesses

    def native_timing_only(self):
        # Collect the full real shape, but execute only the narrower set.
        # This is timing and selection evidence, never full-outcome parity.
        ordinary = read_private(self.private / "ordinary" / "outcomes.json")
        lane, env = self.native_prepare("selected")
        whole = self.collect(lane, env, "full")
        selected, _, witnesses = self.inputs_for_native(whole, ordinary)
        _, actual = self.pytest(lane, env, "exact", selected)
        missing = sum(actual.get(n) != "passed" for n in witnesses)
        print(json.dumps({"selected_timing_only":True, "full_reference_executed":False,
                          "exact_selected_completed":set(actual)==selected,
                          "warm_witnesses":len(witnesses),
                          "warm_witnesses_not_passed":missing}), flush=True)
        if missing or set(actual) != selected:
            raise Refused("selected-timing-witness-mismatch")

    def native(self):
        ordinary = read_private(self.private / "ordinary" / "outcomes.json")
        lane, env = self.native_prepare("reference")
        whole = self.collect(lane, env, "full")
        selected, overlap, witnesses = self.inputs_for_native(whole, ordinary)
        _, full = self.pytest(lane, env, "full", whole)
        lane, env = self.native_prepare("selected")
        observed = self.collect(lane, env, "full")
        if observed != whole:
            raise Refused("native-collection-drift")
        _, native = self.pytest(lane, env, "exact", selected)
        result = reconcile(full, outcome_ids(ordinary), native, overlap, selected)
        result["warm_witnesses"] = len(witnesses)
        result["warm_witnesses_not_passed"] = sum(full[n] != "passed" or native[n] != "passed" for n in witnesses)
        result["audit_passed"] = not any(v for k, v in result.items()
                                         if k not in INFORMATIONAL | {"warm_witnesses"})
        print(json.dumps(result, sort_keys=True), flush=True)
        if not result["audit_passed"]:
            raise Refused("coverage-or-warm-witness-mismatch")


def main(argv):
    stage = "admission"
    try:
        if len(argv) != 5 or argv[0] not in ("ordinary", "native", "native_timing_only"):
            raise Refused("arguments")
        lane, checkout, scratch, commit, tree = argv
        runner = Trial(checkout, scratch, commit, tree)
        stage = lane
        getattr(runner, lane)()
        return 0
    except (OSError, KeyError, ValueError, AttributeError, TypeError, Refused, subprocess.SubprocessError):
        # Child diagnostics and exception data are never sent to an Actions log.
        print("Shadow " + stage + " refused.", file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
