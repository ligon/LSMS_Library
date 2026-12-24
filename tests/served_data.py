"""One rule for when a served-data test may skip.

``get_dataframe`` raises ``FileNotFoundError`` for a source it cannot fetch,
and that is the only thing a data test may read as "no microdata here".
"""
import contextlib

import pytest


@contextlib.contextmanager
def held(what):
    """Skip a served-data test ONLY where a source file is not held here.

    ``get_dataframe`` raises ``FileNotFoundError`` for a source it cannot
    fetch.  Any other exception from the served calls fails the test: a crash
    in the valuation, a refusal (``DonorOverlapError``), a failed wave script
    (``CalledProcessError``).  So a source missing from a script-built table
    (Ethiopia's ``crop_production``) fails rather than skips: ``make``'s error
    does not say whether a source was missing or the script broke (PR #2314
    review, N2).  Missing credentials are the ``requires_s3`` mark's to skip,
    not this helper's.  PR #2287 review, F1; the precedent is
    ``test_farm_participation._delivered`` (PR #2267 review, F2).
    """
    try:
        yield
    except FileNotFoundError as exc:              # no microdata
        pytest.skip(f'{what}: a source file is not held here: {exc}')
