"""GH #2212 / #2166: the producers' consumption aggregates, on the data.

Builds ``consumption`` for every wired country and checks it against the
producers' own files: the EHCVM accounting identity ``dtot = dali + dnal``,
the conventions each country records and the evidence behind them (labels,
and the exact identities ruling S5 admits), the EthiopiaRHS migration (every
value of the old wide table is served, unchanged), ``harmonised=True``, the
join to ``sample()``, and a ``Feature`` that serializes.
"""
from __future__ import annotations

import numpy as np
import pandas as pd
import pyreadstat
import pytest

import sys

import lsms_library as ll
import lsms_library.consumption  # noqa: F401
from lsms_library.data_access import get_data_file
from lsms_library.local_tools import get_dataframe

pytestmark = pytest.mark.requires_s3
K = sys.modules["lsms_library.consumption"]

#: Relative tolerance of dtot = dali + dnal: measured worst 5.95e-08 over the
#: 16 welfare files (ledger); 98% of households differ beyond 1e-9 (float32
#: storage in Burkina Faso), so the identity is tested at 1e-6.
DTOT_RTOL = 1e-6

EHCVM_WAVES = {
    "Benin": ["2018-19", "2021-22"], "Burkina_Faso": ["2018-19", "2021-22"],
    "CotedIvoire": ["2021-22"], "Guinea-Bissau": ["2018-19", "2021-22"],
    "Mali": ["2018-19", "2021-22"], "Niger": ["2018-19", "2021-22"],
    "Senegal": ["2018-19", "2021-22"], "Togo": ["2018", "2021-22"],
}
LABELS = {"dtot": "Conso annuelle totale menage", "dali": "Conso annuelle alim. menage",
          "dnal": "Conso annuelle non alim. menage", "hhsize": "Taille menage"}


def _welfare_files(country, wave):
    """(path under countries_root, absolute path) of each welfare file a wave wires."""
    import yaml
    from pathlib import Path
    from lsms_library.paths import countries_root
    root = Path(countries_root())
    info = yaml.safe_load((root / country / wave / "_" / "data_info.yml").read_text())
    files = info["consumption"]["file"]
    files = files if isinstance(files, list) else [files]
    out = []
    for f in files:
        f = next(iter(f)) if isinstance(f, dict) else f
        rel = Path(country) / wave / "Data" / f
        out.append((str(rel), str(root / rel)))
    return out


@pytest.fixture(scope="module")
def served():
    cache = {}

    def get(country, harmonised=False):
        key = (country, harmonised)
        if key not in cache:
            cache[key] = ll.Country(country).consumption(harmonised=harmonised)
        return cache[key]
    return get


# ---------------------------------------------------------------------------
# EthiopiaRHS: the identities, the conventions, and the migration
# ---------------------------------------------------------------------------

ERHS = {"2004": ("EthiopiaRHS/2004/Data/consumptionaggregates_123456.tab",
                 "paid", "6", "hhsize6", "poor6"),
        "2009": ("EthiopiaRHS/2009/Data/consumptionAggrgates_r7.tab",
                 "pa", "7", "hhsize", "poorpc7")}


def _erhs_file(wave):
    from pathlib import Path
    from lsms_library.paths import countries_root
    return str(Path(countries_root()) / ERHS[wave][0])


def _erhs_raw(wave):
    fn, village, s, size, poor = ERHS[wave]
    df = get_dataframe(_erhs_file(wave))
    return df[df[f"cons{s}"].notna()].copy(), village, s, size, poor


def test_erhs_identities():
    df, village, s, size, _ = _erhs_raw("2004")
    pc = df["cons6"] / df["hhsize6"] / (df["fpi6"] / 100)
    assert np.allclose(df["rconspc6"], pc, rtol=1e-12, atol=0)
    assert (df["food6"] <= df["cons6"]).all()
    full = get_dataframe(_erhs_file("2004"))
    for r in range(1, 7):                       # fpi is village-level, round by round
        assert full.dropna(subset=[f"fpi{r}"]).groupby("paid")[f"fpi{r}"].nunique().max() == 1
    assert full.groupby("paid")[["fpi1", "fpi6"]].first().nunique().min() > 1
    df, village, s, size, _ = _erhs_raw("2009")
    assert np.allclose(df["conspc7"], df["cons7"] / df["hhsize"], rtol=1e-6, atol=0)
    assert np.allclose(df["rconspc7"], df["cons7"] / df["hhsize"] / df["fpi7"], rtol=1e-6, atol=0)
    assert (df["food7"] <= df["cons7"] * (1 + 1e-6)).all()
    assert df.groupby("pa")["fpi7"].nunique().max() == 1 and df["fpi7"].nunique() > 1
    assert df["fpi7"].between(3, 4).all()


def test_erhs_conventions(served):
    df = served("EthiopiaRHS")
    # Country frames put i, t, v first (`_finalize_result`); Feature reorders.
    assert list(df.index.names) == ["i", "t", "v", "Component", "Basis", "Variable"]
    got = {}
    for key, g in df.reset_index().groupby(["t", "Variable", "Component", "Basis"]):
        vals = []
        for col in ("Period", "Prices", "PriceBase"):
            u = {None if pd.isna(x) else x for x in g[col].astype(object)}
            assert len(u) == 1, (key, col, u)
            vals.append(u.pop())
        got[key] = tuple(vals)
    want = {
        ("2004", "cons6", "total", "household"): ("month", "nominal", None),
        ("2004", "food6", "food", "household"): ("month", None, None),
        ("2004", "rconspc6", "total", "per capita"):
            ("month", "spatially and temporally adjusted", None),
        ("2009", "cons7", "total", "household"): (None, "nominal", None),
        ("2009", "food7", "food", "household"): (None, None, None),
        ("2009", "rconspc7", "total", "per capita"):
            (None, "spatially and temporally adjusted", None),
    }
    assert got == want
    assert (df["Currency"] == "ETB").all()


@pytest.mark.parametrize("wave", ["2004", "2009"])
def test_erhs_migration_serves_every_old_value(wave, served):
    """Pivot the long table back to the old wide columns; compare to the file."""
    raw, village, s, size, poor = _erhs_raw(wave)
    old = {"TotalConsumption": f"cons{s}", "FoodConsumption": f"food{s}",
           "RealConsumptionPC": f"rconspc{s}", "HouseholdSize": size,
           "FoodPriceIndex": f"fpi{s}", "Poor": poor}
    df = served("EthiopiaRHS").xs(wave, level="t")
    wide = df["Consumption"].droplevel(["v", "Component", "Basis"]).unstack("Variable")
    per_hh = df.droplevel(["v", "Component", "Basis", "Variable"])
    per_hh = per_hh[~per_hh.index.duplicated()][["HouseholdSize", "FoodPriceIndex", "Poor"]]
    assert len(wide) == len(raw)
    got = pd.DataFrame({
        "TotalConsumption": wide[f"cons{s}"], "FoodConsumption": wide[f"food{s}"],
        "RealConsumptionPC": wide[f"rconspc{s}"]}).join(per_hh)
    got = got.sort_values(list(got.columns)).reset_index(drop=True)
    want = raw[list(old.values())].rename(columns={v: k for k, v in old.items()}).astype(float)
    want = want[got.columns].sort_values(list(got.columns)).reset_index(drop=True)
    pd.testing.assert_frame_equal(got.astype(float), want, check_exact=True)


def test_erhs_harmonised(served):
    h = served("EthiopiaRHS", harmonised=True)
    native = served("EthiopiaRHS")
    cons6 = native.xs(("2004", "cons6"), level=["t", "Variable"])["Consumption"]
    got = h.xs("2004", level="t").droplevel("Variable")["Consumption"]
    pd.testing.assert_series_equal(got.sort_index(), (cons6 * 12).sort_index(), check_names=False)
    assert (h["Derivation"] == f"{K.HARMONISED_KEY}+{K.ANNUALISED_KEY}").all()
    rep = h.attrs[K.ATTRS_KEY]["EthiopiaRHS"]
    assert rep["2004"]["served"] == rep["2004"]["households"] == 1368
    assert rep["2009"]["served"] == 0
    assert rep["2009"]["not_served"]["period_not_stated"] == 1357
