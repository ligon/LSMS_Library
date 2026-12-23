"""Comparisons for tests on released survey files, whose failures name no household.

pytest prints the operands of a failing ``assert``, and pandas lists index entries
in many of its messages.  So reduce to a bool or a plain count first, assert that,
and decorate the test with :func:`names_no_household` for the errors nobody expected.
``--showlocals`` still prints whatever the test holds; do not use it on these files.
Nor does anything here touch captured output: on a cold cache a wave script runs in
its own process, and its traceback or log is printed as the script wrote it.  A small
set in an ``assert`` (waves, regimes) is printed too, so keep ids out of such sets.
"""
from __future__ import annotations

import functools
import warnings

import numpy as np
import pandas as pd


def same_ids(left, right) -> bool:
    """Do two indexes hold the same entries, each once?  Ask before any ``.loc``."""
    return bool(left.is_unique and right.is_unique and set(left) == set(right))


def same_numbers(left, right, atol=0.0) -> bool:
    """Do two aligned objects hold the same numbers, blanks included?

    Text that is not a number is a no; text such as ``"1.0"`` is read as its number.
    """
    try:
        left, right = np.asarray(left, dtype=float), np.asarray(right, dtype=float)
    except (TypeError, ValueError):
        return False
    return left.shape == right.shape and bool(
        np.allclose(left, right, rtol=0, atol=atol, equal_nan=True))


def same_labels(left, right) -> bool:
    """Do two aligned series hold the same labels, blanks included?"""
    left, right = (pd.Series(x).astype("string").str.strip().fillna("").tolist()
                   for x in (left, right))
    return left == right


def equal_frames(left, right, **kwargs) -> bool:
    """``assert_frame_equal`` as a bool: its own message prints index entries."""
    try:
        pd.testing.assert_frame_equal(left, right, **kwargs)
    except AssertionError:
        return False
    return True


def names_no_household(test):
    """Replace an error raised below the test's own ``assert`` with its type and line.

    Warnings are silenced: pytest lists them, and the library's name the rows they
    are about.
    """
    @functools.wraps(test)
    def quiet(*args, **kwargs):
        try:
            with warnings.catch_warnings():
                warnings.simplefilter("ignore")
                return test(*args, **kwargs)
        except Exception as error:
            frames, step = [], error.__traceback__
            while step is not None:
                frames.append((step.tb_frame.f_code, step.tb_lineno))
                step = step.tb_next
            own = [line for code, line in frames if code is test.__code__]
            if isinstance(error, AssertionError) and frames[-1][0] is test.__code__:
                raise
            message = f"{type(error).__name__} at line {own[-1] if own else '?'} of the test file"
        raise AssertionError(message)       # outside the handler, so nothing is chained
    return quiet
