"""GH #1910: Cambodia 2019-20 serves no ``Irrigated`` column.

``hh_sec_8.dta`` ``s08q07`` is "Is there a secondary current use of this
parcel?", not irrigation, and no 2019-20 file asks about irrigation (see
``Cambodia/_/CONTENTS.org``).  These are config-only checks: they read the
YAML and the country's resources, never the data.
"""
from __future__ import annotations

import yaml

from lsms_library import Country
from lsms_library.country import _required_scheme_columns
from lsms_library.paths import countries_root

CAMBODIA = countries_root() / "Cambodia"


def _plot_features_myvars():
    info = yaml.safe_load((CAMBODIA / "2019-20" / "_" / "data_info.yml").read_text())
    return info["plot_features"]["myvars"]


def test_s08q07_is_not_wired_to_any_plot_features_column():
    sources = {
        name: (spec[0] if isinstance(spec, list) else spec)
        for name, spec in _plot_features_myvars().items()
    }
    assert "s08q07" not in sources.values(), sources


def test_irrigated_is_neither_wired_nor_declared():
    assert "Irrigated" not in _plot_features_myvars()
    entry = Country("Cambodia").resources["Data Scheme"]["plot_features"]
    assert "Irrigated" not in entry
    # The shared required-column reading the build guards use.
    assert "Irrigated" not in _required_scheme_columns(entry)
