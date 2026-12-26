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
# EHCVM: the files, then the served table
# ---------------------------------------------------------------------------

@pytest.mark.parametrize("country,wave", [(c, w) for c, ws in EHCVM_WAVES.items() for w in ws])
def test_ehcvm_file_labels_and_identity(country, wave):
    for rel, fn in _welfare_files(country, wave):
        _, meta = pyreadstat.read_dta(str(get_data_file(rel)), metadataonly=True)
        labels = dict(zip(meta.column_names, meta.column_labels))
        for var, text in LABELS.items():
            assert labels[var] == text, (fn, var, labels[var])
        df = get_dataframe(fn)
        total, parts = df["dtot"].astype(float), df["dali"].astype(float) + df["dnal"].astype(float)
        rel = (total - parts).abs() / total.abs()
        assert rel.max() <= DTOT_RTOL, (fn, rel.max())
        assert (df["hhsize"] > 0).all() and df["dtot"].notna().all()


@pytest.mark.parametrize("country", sorted(EHCVM_WAVES))
def test_ehcvm_served(country, served):
    df = served(country)
    # Country frames put i, t, v first (`_finalize_result`); Feature reorders.
    assert list(df.index.names) == ["i", "t", "v", "Component", "Basis", "Variable"]
    assert not df.index.has_duplicates
    assert sorted(df.index.get_level_values("t").unique()) == sorted(EHCVM_WAVES[country])
    idx = df.index.to_frame(index=False)
    assert set(map(tuple, idx[["Component", "Basis", "Variable"]].drop_duplicates().to_numpy())) == {
        ("total", "household", "dtot"), ("food", "household", "dali"),
        ("nonfood", "household", "dnal")}
    assert (df["Period"] == "year").all()
    assert df["Prices"].isna().all() and df["PriceBase"].isna().all()
    assert (df["Currency"] == "XOF").all()
    assert (df["HouseholdSize"] > 0).all()
    wide = df["Consumption"].droplevel(["Basis", "Component"]).unstack("Variable")
    rel = (wide["dtot"] - wide["dali"] - wide["dnal"]).abs() / wide["dtot"].abs()
    assert rel.max() <= DTOT_RTOL
    # Every household of every wave carries a cluster (the join to sample()).
    assert df.index.get_level_values("v").notna().all()


@pytest.mark.parametrize("country", sorted(EHCVM_WAVES))
def test_ehcvm_served_count_equals_the_files(country, served):
    df = served(country)
    for wave in EHCVM_WAVES[country]:
        n = sum(len(get_dataframe(f)) for _, f in _welfare_files(country, wave))
        got = df.xs(wave, level="t").index.get_level_values("i").nunique()
        assert got == n, (wave, got, n)


@pytest.mark.parametrize("country", sorted(EHCVM_WAVES))
def test_ehcvm_harmonised_is_dtot(country, served):
    native, h = served(country), served(country, harmonised=True)
    dtot = native.xs("dtot", level="Variable", drop_level=False)["Consumption"]
    pd.testing.assert_series_equal(h["Consumption"].sort_index(), dtot.sort_index())
    assert (h["Derivation"] == K.HARMONISED_KEY).all()
    assert h["Prices"].isna().all()
    rep = h.attrs[K.ATTRS_KEY][country]
    for wave, r in rep.items():
        assert r["served"] == r["households"] == r["as_served"] == r["prices_not_stated"]
    assert h.attrs["derivations"][country][K.HARMONISED_KEY]["rows"] == len(h)
    assert K.HARMONISED_KEY not in (native.attrs.get("derivations") or {}).get(country, {})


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


# ---------------------------------------------------------------------------
# Feature
# ---------------------------------------------------------------------------

@pytest.mark.parametrize("harmonised", [False, True])
def test_feature_assembles_and_serializes(tmp_path, harmonised):
    # The five countries of stage 2: tests/test_consumption_stage2.py.
    df = ll.Feature("consumption")([*EHCVM_WAVES, "EthiopiaRHS"], harmonised=harmonised)
    assert df.index.names[0] == "country"
    assert set(df.index.names) == {"country", "t", "v", "i", "Component", "Basis", "Variable"}
    assert set(df.index.get_level_values("country")) == set(EHCVM_WAVES) | {"EthiopiaRHS"}
    if harmonised:
        assert set(df.attrs[K.ATTRS_KEY]) == set(EHCVM_WAVES) | {"EthiopiaRHS"}
    else:
        assert K.ATTRS_KEY not in df.attrs
    # Ruling S1 (b): the conventions stay visible, NA where unstated.
    assert set(K.CONVENTION_COLUMNS) <= set(df.columns)
    path = tmp_path / "consumption.parquet"
    df.to_parquet(path)
    back = pd.read_parquet(path)
    pd.testing.assert_frame_equal(back, df, check_dtype=False, check_index_type=False)


@pytest.mark.parametrize("harmonised", [False, True])
def test_feature_ehcvm_only_keeps_the_unstated_conventions(harmonised):
    df = ll.Feature("consumption")(["Mali", "Niger"], harmonised=harmonised)
    assert set(K.CONVENTION_COLUMNS) <= set(df.columns)
    assert df["Prices"].isna().all() and df["PriceBase"].isna().all()
    assert (df["Period"] == "year").all()


# ---------------------------------------------------------------------------
# The registry's inputs callables, and a wave with no aggregate file
# ---------------------------------------------------------------------------

@pytest.mark.parametrize("country", ["Mali", "EthiopiaRHS"])
def test_registry_inputs_join_to_the_served_rows(country, served):
    D = sys.modules["lsms_library.derivations"]
    h = served(country, harmonised=True)
    recs = D.records_for(country, "consumption")
    for key in (K.HARMONISED_KEY, K.ANNUALISED_KEY):
        if key not in recs:
            continue
        inputs = D.call_inputs(recs[key], country=country)
        stamped = h[h["Derivation"].str.contains(key, regex=False)]
        assert len(stamped) and len(inputs)
        # Every stamped row was chosen from a row the inputs return, under the
        # same key (a harmonised row keeps its source row's index).
        assert stamped.index.isin(inputs.index).all(), key
        if key != K.HARMONISED_KEY:
            # A scaling's inputs are exactly the rows it scaled (PR #2262
            # review, finding 5): EthiopiaRHS 2004, 1,368 cons6 rows.
            assert inputs.index.sort_values().equals(stamped.index.sort_values()), key
    if country == "EthiopiaRHS":
        ann = D.call_inputs(recs[K.ANNUALISED_KEY], country=country)
        assert len(ann) == 1368
        assert set(ann.index.get_level_values("Variable")) == {"cons6"}


_STAMP_SCRIPT = """
import sys, warnings
warnings.simplefilter("ignore")
import lsms_library as ll
c = ll.Country(sys.argv[1])
if sys.argv[2] == "inputs":
    c.derivation_inputs("::consumption::harmonised-total")
else:
    c.consumption()
"""


def _stamps(root, country):
    """{parquet under the country: (cache hash, missing-code audit)}."""
    import pyarrow.parquet as pq
    from pathlib import Path
    out = {}
    for f in sorted((Path(root) / country).rglob("*.parquet")):
        md = pq.read_schema(f).metadata or {}
        out[str(f.relative_to(root))] = (md.get(b"lsms_cache_hash"),
                                         md.get(b"lsms_missing_code_audit"))
    return out


def test_inputs_first_caches_what_a_read_caches(tmp_path):
    """PR #2262 review, finding 1.  ``call_inputs`` runs an inputs callable with
    missing-value decoding off; this one reads the served table, so on a cold
    root it builds and caches ``consumption`` and ``sample``.  Built with
    decoding off, they were written without their missing-code report and
    under the ordinary hash, so nothing rebuilt them (Niger lost 5 reports).
    Each root is cold; the stamps after asking for the inputs first must be
    those after an ordinary read."""
    import os
    import subprocess
    country = "Niger"
    procs = {}
    for mode in ("inputs", "read"):
        root = tmp_path / mode
        root.mkdir()
        env = dict(os.environ, LSMS_DATA_DIR=str(root))
        env.pop("LSMS_NO_CACHE", None)
        procs[mode] = subprocess.Popen(
            [sys.executable, "-c", _STAMP_SCRIPT, country, mode], env=env,
            stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
    for mode, proc in procs.items():
        out, _ = proc.communicate(timeout=1800)
        assert proc.returncode == 0, (mode, out[-4000:])
    first = _stamps(tmp_path / "inputs", country)
    read = _stamps(tmp_path / "read", country)
    assert any(audit for _, audit in read.values()), "no missing-code report: a vacuous test"
    assert first == read


@pytest.mark.parametrize("harmonised", [False, True])
def test_a_wave_without_an_aggregate_file(harmonised):
    """Mali 2014-15 (EACI) declares no `consumption` block."""
    df = ll.Country("Mali").consumption(waves=["2014-15"], harmonised=harmonised)
    assert len(df) == 0
