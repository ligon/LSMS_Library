"""Protect synchronous Python output from the Section 2A held readers."""
from contextlib import redirect_stderr, redirect_stdout
from functools import wraps
import os

from tests._held_checks import private_held_check


def private_section2a_check(check):
    """Include reader prints, even when a module fixture fails in setup."""
    @private_held_check
    @wraps(check)
    def run(*args, **kwargs):
        with open(os.devnull, "w", encoding="utf-8") as sink:
            with redirect_stdout(sink), redirect_stderr(sink):
                return check(*args, **kwargs)

    return run
