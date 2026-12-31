"""Test-only protection for synchronous held-data checks."""
from functools import wraps
import logging
import sys
import warnings

import pytest


def private_held_check(check):
    """Keep exceptions, Python warnings and logs local to this check.

    Put this below pytest decorators, including on fixtures that read the
    source. Logging suppression is process-wide during the call. Use safe
    parameter IDs and skips. Handle printed output and subprocesses separately.
    """
    @wraps(check)
    def run(*args, **kwargs):
        previous = logging.root.manager.disable
        try:
            # Pytest reports these separately from assertion tracebacks, even
            # in successful JUnit cases. Preserve warning-as-error policies.
            logging.disable(max(previous, sys.maxsize))
            with warnings.catch_warnings(record=True):
                return check(*args, **kwargs)
        except (Exception, pytest.fail.Exception):
            # Never chain a reader error or expose rewritten assertion locals.
            pass
        finally:
            logging.disable(previous)
        pytest.fail(f"{check.__name__} failed during a held comparison", pytrace=False)

    return run
