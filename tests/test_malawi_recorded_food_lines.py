"""Malawi's food scripts drop the empty food lines before reading the text."""
from __future__ import annotations

import importlib.util

import pandas as pd

from lsms_library.paths import countries_root


def _malawi():
    path = countries_root() / "Malawi" / "_" / "malawi.py"
    spec = importlib.util.spec_from_file_location("malawi_recorded_lines", path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def test_lines_with_no_quantity_acquired_and_no_payment_are_dropped_early():
    """Only those: what food_acquired_to_canonical would drop at the end."""
    def line(**amounts):
        blank = dict.fromkeys(["quantity_bought", "quantity_produced", "quantity_gifted", "expenditure"])
        return {**blank, "quantity_consumed": 1.0, **amounts}
    lines = pd.DataFrame([
        line(), line(quantity_bought=0.0, expenditure=0.0), line(quantity_bought=1.0),
        line(quantity_bought=0.0, expenditure=5.0), line(quantity_produced=1.0),
        line(quantity_gifted=1.0)], dtype=float)
    assert _malawi().recorded_food_lines(lines).index.tolist() == [2, 3, 4, 5]
