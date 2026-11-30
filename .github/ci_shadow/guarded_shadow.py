"""Local-only inputs and fail-closed selection for the advisory CI split."""
import importlib.util
import json
import os
from pathlib import Path
import re
import stat
import sys

PATH = r"tests/(?:[A-Za-z0-9_]+/)*test_[A-Za-z0-9_]+\.py"
SELECTOR = re.compile(PATH + r"(?:::[A-Za-z_][A-Za-z0-9_]*)*")
OUTCOMES = {"passed", "skipped", "xfailed", "xpassed"}
MAX_BYTES = 32 * 1024 * 1024


def checked_dir(p):
    p = Path(p)
    if p.is_symlink() or not p.is_dir():
        raise ValueError("private dir")
    mode = p.stat()
    if mode.st_uid != os.getuid() or stat.S_IMODE(mode.st_mode) != 0o700:
        raise ValueError("private dir")
    return p


def read_private(path):
    p = Path(path)
    checked_dir(p.parent)
    fd = os.open(p, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    with os.fdopen(fd, "rb") as fp:
        info = os.fstat(fp.fileno())
        if not stat.S_ISREG(info.st_mode) or info.st_uid != os.getuid() or stat.S_IMODE(info.st_mode) != 0o600:
            raise ValueError("private file")
        if info.st_size > MAX_BYTES:
            raise ValueError("file limit")
        body = fp.read(MAX_BYTES + 1)
        if len(body) > MAX_BYTES:
            raise ValueError("file limit")
        return json.loads(body)


def write_private(path, value):
    p = Path(path)
    checked_dir(p.parent)
    fd = os.open(p, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o600)
    with os.fdopen(fd, "w") as fp:
        json.dump(value, fp, sort_keys=True)
        fp.write("\n")


def identifiers(data):
    if not isinstance(data, dict) or not data or not all(isinstance(k, str) and k for k in data):
        raise ValueError("invalid identifiers")
    return set(data)


def expected_ids(data):
    if not isinstance(data, list) or not data or not all(isinstance(k, str) and k for k in data):
        raise ValueError("invalid selection")
    if len(data) != len(set(data)):
        raise ValueError("duplicate")
    return set(data)


def outcome_ids(record):
    if not isinstance(record, dict) or record.get("audit_passed") is not True:
        raise ValueError("invalid receipt")
    outcomes = record.get("outcomes")
    identifiers(outcomes)
    if not all(isinstance(v, str) and v in OUTCOMES for v in outcomes.values()):
        raise ValueError("invalid outcome")
    return outcomes


def known_overlap(full, rules):
    if not isinstance(rules, list) or not rules or not all(isinstance(r, str) and SELECTOR.fullmatch(r) for r in rules):
        raise ValueError("invalid review rules")
    if len(rules) != len(set(rules)):
        raise ValueError("duplicated rule")
    keep = set()
    for rule in rules:
        if "::" in rule:
            candidates = {k for k in full if k == rule or k.startswith(rule + "[")}
        else:
            candidates = {k for k in full if k.startswith(rule + "::")}
        if not candidates:
            raise ValueError("stale review rule")
        keep.update(candidates)
    return keep


def plan(full, ordinary_record, rules):
    all_ids = identifiers(full)
    if not all(type(flag) is bool for flag in full.values()):
        raise ValueError("invalid marked flags")
    ordinary = outcome_ids(ordinary_record)
    marked = {n for n, is_marked in full.items() if is_marked}
    if set(ordinary) != all_ids - marked:
        raise ValueError("credentialed collection drift")
    overlap = known_overlap(all_ids, rules)
    hidden = {n for n, value in ordinary.items() if value == "skipped"}
    selected = marked | overlap | hidden
    if not selected or selected == all_ids:
        raise ValueError("no measurable partition")
    return selected, overlap, {
        "full_collected": len(all_ids),
        "ordinary_terminal": len(ordinary),
        "marked": len(marked),
        "ordinary_skips_preserved": len(hidden),
        "reviewed_overlap": len(overlap),
        "protected_selected": len(selected),
        "overlap_total": len(selected & ordinary.keys()),
    }


def assert_repo_gate(root, expected):
    config = Path(root) / "tests/conftest.py"
    spec = importlib.util.spec_from_file_location("_shadow_checkout_gate", config)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    if module.aws_creds_available() is not expected:
        raise ValueError("credential shape")


def main(argv):
    try:
        if len(argv) != 5:
            raise ValueError("arguments")
        selection, overlap, summary = plan(*(read_private(p) for p in argv[:3]))
        write_private(argv[3], sorted(selection))
        write_private(argv[4], sorted(overlap))
    except (OSError, ValueError, TypeError, AttributeError):
        print("Shadow plan refused.", file=sys.stderr)
        return 1
    print(json.dumps(summary, sort_keys=True))
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
