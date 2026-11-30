"""Prototype final step for one required context. No skipped chosen lane passes."""
import sys


def admit(mode, receipt, docs, full):
    if receipt != "success":
        return False
    return ((mode == "docs" and docs == "success" and full == "skipped")
            or (mode == "full" and full == "success" and docs == "skipped"))


if __name__ == "__main__":
    sys.exit(0 if len(sys.argv)==5 and admit(*sys.argv[1:]) else 2)
