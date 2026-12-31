"""Keep Malawi sale records out of pytest failure reports and skip reasons."""
from contextlib import redirect_stderr, redirect_stdout
from functools import wraps
import os
import warnings

import pytest


def protect_sale_data(check):
    """Report a failed check by its test name, outside the original traceback."""
    @wraps(check)
    def run(*args, **kwargs):
        with warnings.catch_warnings(), open(os.devnull, "w") as sink:
            warnings.simplefilter("ignore")
            try:
                with redirect_stdout(sink), redirect_stderr(sink):
                    return check(*args, **kwargs)
            except FileNotFoundError:
                missing = True
            except Exception:
                missing = False
        if missing:
            pytest.skip("Malawi sale source unavailable")
        pytest.fail("Malawi sale check failed", pytrace=False)
    return run
