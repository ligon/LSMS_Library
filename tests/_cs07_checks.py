"""Keep output from the CS07 readers inside the held test boundary."""
from contextlib import redirect_stderr, redirect_stdout
from functools import wraps
import os

from tests._held_checks import private_held_check


def private_cs07_check(check):
    @private_held_check
    @wraps(check)
    def run(*args, **kwargs):
        with open(os.devnull, "w", encoding="utf-8") as sink:
            with redirect_stdout(sink), redirect_stderr(sink):
                return check(*args, **kwargs)

    return run
