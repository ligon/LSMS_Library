"""Test-only protection for exceptions from synchronous held-data checks."""
from functools import wraps

import pytest


def private_held_check(check):
    """Preserve the check and its signature, withholding failure details.

    Put this below pytest decorators, including on fixtures that read the
    source. Use safe parameter IDs, skips, warnings and logs separately.
    """
    @wraps(check)
    def run(*args, **kwargs):
        try:
            return check(*args, **kwargs)
        except (Exception, pytest.fail.Exception):
            # Never chain a reader error or expose rewritten assertion locals.
            pass
        pytest.fail(f"{check.__name__} failed during a held comparison", pytrace=False)

    return run
