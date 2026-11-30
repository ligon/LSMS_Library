"""Compare admitted private native and ordinary outcomes with fixed public fields."""
import json
import sys

from guarded_shadow import expected_ids, outcome_ids, read_private


def reconcile(full, ordinary, protected, keep, selection):
    all_nodes, plain, native = set(full), set(ordinary), set(protected)
    skips = {n for n, value in ordinary.items() if value == "skipped"}
    required = keep | skips
    got = plain | native
    return {
        "full": len(all_nodes),
        "ordinary": len(plain),
        "native": len(native),
        "overlap": len(plain & native),
        "reviewed_overlap_nodes": len(keep),
        "missing_nodes": len(all_nodes - got),
        "unexpected_nodes": len(got - all_nodes),
        "stale_overlap_entries": len(keep - all_nodes),
        "ordinary_skips_not_replayed_in_protected": len(skips - native),
        "required_protected_misses": len(required - native),
        "selection_mismatch": len(selection ^ native),
        "full_outcome_mismatches": sum((protected[n] if n in protected else ordinary[n]) != full[n]
                                       for n in all_nodes & got),
    }


def main(argv):
    if len(argv) != 5:
        print("Shadow comparison refused.", file=sys.stderr)
        return 1
    try:
        paths = [read_private(p) for p in argv]
        a, b, c = (outcome_ids(record) for record in paths[:3])
        report = reconcile(a, b, c, *(expected_ids(data) for data in paths[3:]))
    except (OSError, ValueError, TypeError, AttributeError):
        print("Shadow comparison refused.", file=sys.stderr)
        return 1
    informational = {"full", "ordinary", "native", "overlap", "reviewed_overlap_nodes"}
    report["audit_passed"] = not any(v for k, v in report.items() if k not in informational)
    print(json.dumps(report, sort_keys=True))
    return 0 if report["audit_passed"] else 1


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
