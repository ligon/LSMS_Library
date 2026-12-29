"""GH #2369: the IHS3 kilogram factors carry the right region.

``Malawi/2010-11/_/ihs3_conversions.csv`` transcribes Appendix D, "Regional
mean item unit conversion factors", of ``Malawi/2010-11/Documentation/
Malawi_IHS3_Food_Item_Conversion_Factors.pdf`` (pp. 17-21), whose columns are
North, Central, South.  Until #2369 the Central and Southern labels were
exchanged on every item and unit.  2010-11, 2013-14 and 2016-17 read the file.

Config only: no microdata is read.
"""
from __future__ import annotations

import hashlib
import os

import pandas as pd
import pytest

import lsms_library.local_tools as local_tools
from lsms_library import Country
from lsms_library.paths import countries_root

CSV = "Malawi/2010-11/_/ihs3_conversions.csv"

# (item as the CSV spells it, unit code): (North, Central, South), as printed.
PDF = {
    # p. 17
    ("Maize ufa mgaiwa normal flour", "21"): (2.95, 2.10, 3.81),
    ("Maize ufa refined fine flour", "4"): (1.83, 5.02, 3.11),
    ("Maize grain not as ufa", "4B"): (9.19, 8.41, 6.77),
    ("Rice", "21"): (4.20, 0.96, 1.78),
    # p. 18
    ("Cassava tubers", "9A"): (0.13, 0.18, 0.21),
    ("White sweet potato", "10"): (1.11, 1.82, 1.26),
    ("Irish potato", "4"): (3.01, 3.23, 4.49),
    # p. 21
    ("Banana", "8C"): (1.18, 1.99, 2.10),
    ("Pineapple", "9"): (1.67, 0.95, 0.94),
    ("Papaya", "9"): (1.41, 1.29, 0.96),
    ("Sugar", "16"): (0.21, 0.48, 0.34),
    ("Salt", "9"): (0.96, 0.94, 0.23),
}
# Each printed column added up over the 277 item-unit rows of pp. 17-21.
PDF_COLUMN_SUMS = {"North": 472.75, "Central": 480.41, "Southern": 465.59}
# SHA-256 of the 831 printed cells, one sorted line each: item|unit|region|value.
# Computed from the PDF's text, not from the CSV.
PDF_SHA256 = "4d884086972c2a7b16bc2f7defff4d8f44612c616199217c85be97f121d3faa1"


@pytest.fixture(scope="module")
def factors() -> pd.DataFrame:
    df = pd.read_csv(countries_root() / CSV, dtype={"unit_code": str})
    return df.pivot(index=["item_name", "unit_code"], columns="region",
                    values="factor")


def test_named_cells_match_the_pdf(factors):
    got = {k: tuple(factors.loc[k, ["North", "Central", "Southern"]]) for k in PDF}
    assert got == PDF


def test_every_column_adds_up_to_the_pdf(factors):
    assert len(factors) == 277 and factors.notna().all().all()
    assert factors.sum().round(2).to_dict() == PDF_COLUMN_SUMS


def test_all_831_cells_are_the_pdfs(factors):
    """Catches what the sums cannot: errors that cancel within a column, such
    as powdered milk's two units with their regions exchanged.  The digest
    reads two decimals, as the PDF prints, so the first line refuses a CSV value
    with more: without it a change under 0.005 kg would pass."""
    assert (factors.round(2) == factors).all().all()
    cells = sorted(f"{item}|{unit}|{region}|{value:.2f}"
                   for (item, unit, region), value in factors.stack().items())
    assert len(cells) == 831
    assert hashlib.sha256("\n".join(cells).encode()).hexdigest() == PDF_SHA256


@pytest.mark.parametrize("wave, reads", [
    ("2010-11", True), ("2013-14", True), ("2016-17", True), ("2019-20", False)])
def test_an_edit_makes_each_reading_waves_food_stale(monkeypatch, wave, reads):
    """2013-14 and 2016-17 read the file from another wave's folder; their own
    keys must still move with it, or a cached wave table outlives a fix."""
    csv = os.path.realpath(countries_root() / CSV)
    visit = Country("Malawi", preload_panel_ids=False)[wave]
    before = visit._input_hash("food_acquired")
    assert before is not None

    real = local_tools.cached_file_hash

    def edited(path):
        h = real(path)
        return h + "X" if h and os.path.realpath(path) == csv else h

    monkeypatch.setattr(local_tools, "cached_file_hash", edited)
    monkeypatch.setattr("lsms_library.country.cached_file_hash", edited)
    assert (visit._input_hash("food_acquired") != before) is reads
