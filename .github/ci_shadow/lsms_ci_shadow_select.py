"""Apply a private exact-id selection after the repository's collection hooks."""
import os

import pytest

from guarded_shadow import assert_repo_gate, expected_ids, read_private, write_private


@pytest.hookimpl(wrapper=True, tryfirst=True)
def pytest_collection_modifyitems(config, items):
    result = yield
    if config.option.keyword or config.option.markexpr:
        # Prevent a second filter from counteracting the pinned identity set.
        raise pytest.UsageError("Shadow selection forbids -m and -k.")
    mode = os.environ.get("LSMS_SHADOW_MODE")
    gate = os.environ.get("LSMS_SHADOW_CREDENTIAL_GATE")
    try:
        if gate in {"absent", "native"}:
            assert_repo_gate(config.rootpath, gate == "native")
        elif gate is not None:
            raise ValueError("invalid gate")
        identities = {item.nodeid: "requires_s3" in item.keywords for item in items}
        if not identities or len(identities) != len(items):
            raise ValueError("empty or duplicate collection")
        if mode == "ordinary":
            selected = {n for n, marked in identities.items() if not marked}
        elif mode == "exact":
            selected = expected_ids(read_private(os.environ["LSMS_SHADOW_SELECTION"]))
        elif mode == "full":
            selected = identities.keys()
        else:
            raise ValueError("invalid mode")
        if not selected or selected - identities.keys():
            raise ValueError("invalid selection")
        path = os.environ.get("LSMS_SHADOW_SNAPSHOT")
        if path:
            if not config.option.collectonly or hasattr(config, "workerinput"):
                raise ValueError("snapshot requires controller collect-only")
            write_private(path, {n: identities[n] for n in selected})
    except (OSError, ValueError, TypeError, AttributeError, KeyError):
        raise pytest.UsageError("Shadow selection or credential shape refused.") from None
    split = [item for item in items if item.nodeid not in selected]
    items[:] = [item for item in items if item.nodeid in selected]
    if split:
        config.hook.pytest_deselected(items=split)

    return result
