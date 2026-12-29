"""GH #2212 / #2166: the producers' consumption aggregates, on the data.

Builds ``consumption`` for every wired country and checks it against the
producers' own files: the EHCVM accounting identity ``dtot = dali + dnal``,
the conventions each country records and the evidence behind them (labels,
and the exact identities ruling S5 admits), the EthiopiaRHS migration (every
value of the old wide table is served, unchanged), ``harmonised=True``, the
join to ``sample()``, and a ``Feature`` that serializes.
"""
from __future__ import annotations

from pathlib import Path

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
ECVMA = {"2011-12": 3859, "2014-15": 3617}
LABELS = {"dtot": "Conso annuelle totale menage", "dali": "Conso annuelle alim. menage",
          "dnal": "Conso annuelle non alim. menage", "hhsize": "Taille menage"}


def _welfare_files(country, wave):
    """(path under countries_root, absolute path) of each welfare file a wave wires."""
    import yaml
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
    if country == "Niger":
        waves = df.index.get_level_values("t")
        assert set(waves) == set(ECVMA) | set(EHCVM_WAVES[country])
        df = df[waves.isin(EHCVM_WAVES[country])]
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
    if country == "Niger":
        native = native[native.index.get_level_values("t").isin(EHCVM_WAVES[country])]
    dtot = native.xs("dtot", level="Variable", drop_level=False)["Consumption"]
    pd.testing.assert_series_equal(h["Consumption"].sort_index(), dtot.sort_index())
    assert (h["Derivation"] == K.HARMONISED_KEY).all()
    assert h["Prices"].isna().all()
    rep = h.attrs[K.ATTRS_KEY][country]
    if country == "Niger":
        assert set(rep) == set(ECVMA) | set(EHCVM_WAVES[country])
        for wave, households in ECVMA.items():
            assert rep[wave]["served"] == 0
            assert rep[wave]["households"] == rep[wave]["not_served"]["no_eligible_total"] == households
        rep = {w: rep[w] for w in EHCVM_WAVES[country]}
    for wave, r in rep.items():
        assert r["served"] == r["households"] == r["as_served"] == r["prices_not_stated"]
    assert h.attrs["derivations"][country][K.HARMONISED_KEY]["rows"] == len(h)
    assert K.HARMONISED_KEY not in (native.attrs.get("derivations") or {}).get(country, {})


# ---------------------------------------------------------------------------
# Niger ECVMA (#2585). Annual household aggregates spanning two visits.
# ---------------------------------------------------------------------------

# Per milieu, a P2-only multiplier fitted to the released annual items. Each
# lies in the intersection of the binary32 rounding intervals for that zone.
# Evidence for the price convention only. No builder applies these factors.
_ECVMA_MULTIPLIERS = {
    "2011-12": (0.941706081, 0.986563893, 1.050267712, 1.049514125, 0.931581353),
    "2014-15": (1.093709528, 1.056842816, 1.1452967185, 1.066970774, 1.013166750),
}


def _ecvma(wave, file=None, *, columns=None):
    (_, path), = _welfare_files("Niger", wave)
    path = Path(path) if file is None else Path(path).with_name(file + ".dta")
    return get_dataframe(path, convert_categoricals=False, missing_codes=False, columns=columns)


def _ecvma_index(frame, keys):
    indexed = frame.set_index(keys)
    assert indexed.index.is_unique
    return indexed


@pytest.mark.parametrize("wave", ECVMA)
def test_ecvma_first_visit_exception_against_annual_items(wave):
    """GH #2025–26. Annual processing of flour and beans is item-specific."""
    early = wave == "2011-12"
    keys = ["grappe", "menage"] if early else ["grappe", "menage", "extension"]
    survey = "ecvmaali_p1" if early else "ECVMA2_MS12P1"
    item, value = ("ms13q01", "ms13q03c") if early else ("ms12q01", "ms12q04c")
    code, mode, amount = (704, 1, 999995) if early else (731, 2, 12000000)
    grid = _ecvma(wave, survey).rename(columns=str.lower)
    hit = grid.loc[grid.passage.eq(1) & grid[item].eq(code) & grid[value].eq(amount), keys]
    assert len(hit) == 1 and hit.notna().all().all()
    # Count every copy before any welfare filter. Keep the survey answers.
    annual = _ecvma(wave, f"ECVMA{wave[:4]}_P1P2_Conso").rename(columns=str.lower)
    items = annual[annual.passage.eq(1) & annual.codpr.eq(code) & annual.modep.eq(mode)]
    matched = hit.merge(items, on=keys, validate="one_to_many")
    # At the same item and source, compare each positive peer at file precision.
    # For beans also require the same unit as the exceptional own-production line.
    peers = grid[grid.passage.eq(1) & grid[item].eq(code)
                 & grid[value].gt(0) & grid[value].ne(amount)]
    if not early:
        peers = peers[peers.ms12q04b.eq(2) & peers.ms12q04a.gt(0)]
    comparison = peers[keys + [value]].merge(items[keys + ["depan"]], on=keys,
                                               how="left", validate="one_to_one")
    assert len(comparison) == (79 if early else 393)
    assert comparison.depan.eq(_f32(comparison[value].astype(float) * 365 / 14)).all()
    if early:
        assert matched.empty
    else:
        assert len(matched) == 1
        assert matched.depan.item() == np.float32(600 * 365 / 14)


def _f32(series):
    """Round to source precision, then accumulate or divide in double precision."""
    return series.astype("float32").astype("float64")


@pytest.mark.parametrize("wave", ECVMA)
def test_ecvma_annual_items_and_price_adjustment(wave):
    early = wave == "2011-12"
    keys = ["grappe", "menage"] if early else ["GRAPPE", "MENAGE", "EXTENSION"]
    welfare = _ecvma(wave)
    file = "ECVMA2011_P1P2_Conso" if early else "ECVMA2014_P1P2_Conso"
    annual = _ecvma(wave, file)
    (relative_path, _), = _welfare_files("Niger", wave)
    path = Path(relative_path).with_name(file + ".dta")
    _, meta = pyreadstat.read_dta(str(get_data_file(str(path))), metadataonly=True)
    assert meta.column_names_to_labels["depan"] == "Dépense annuelle"
    if early:
        assert welfare.equals(_ecvma(wave, "ECVMA2011_Welfare"))
        assert annual.equals(_ecvma(wave, file + "_en"))
    assert len(annual) == (306338 if early else 322359)
    assert annual.duplicated().sum() == (0 if early else 10)
    # The 109 cover-only households have annual items too. In 2014 ten
    # repeated lines contribute to food, so do not deduplicate the items.
    d = _ecvma_index(welfare, keys)
    passage_count = annual.groupby(keys)["passage"].nunique()
    assert len(passage_count) == (3968 if early else 3617)
    assert passage_count.eq(2).all()
    assert d.index.isin(passage_count.index).all()
    if early:
        cover = _ecvma(wave, "ecvmamen_p1_en", columns=keys)
        assert _ecvma_index(cover, keys).index.isin(passage_count.index).all()
    lines = annual.join(d["milieu"], on=keys, how="inner", validate="m:1")
    prices = lines["milieu"].map(dict(enumerate(_ECVMA_MULTIPLIERS[wave], 1)))
    adjust = lines["passage"].eq(2) & lines["codpr"].between(701, 797)
    food = lines["codpr"].between(701, 825) & ~lines["codpr"].isin([798, 799, 807, 825])
    assert set(prices) == set(_ECVMA_MULTIPLIERS[wave])
    amount = _f32(lines["depan"] * prices.where(adjust, 1.0))
    parts = (lines.assign(amount=amount, food=food).groupby(keys + ["food"])["amount"]
             .sum().unstack().reindex(d.index))
    assert parts[True].eq(d["dalim"]).all()
    assert parts[False].eq(d["dnali"]).all()
    assert _f32(parts[True] + parts[False]).eq(d["dtot"]).all()
    # Even for nonfood, skipping the per-item rounding changes one 2014 sum.
    unrounded = lines.loc[~food].groupby(keys)["depan"].sum().reindex(d.index)
    error = (unrounded - d["dnali"]).abs()
    assert error.ne(0).sum() == (0 if early else 1)
    assert error.max() == (0 if early else 0.000244140625)
    if not early:
        # These are annual item lines, distinct from the unique welfare records.
        repeated = lines.duplicated()
        assert lines.duplicated(keep=False).sum() == 20
        assert (repeated & adjust).sum() == 10
        assert len(lines.loc[repeated, keys].drop_duplicates()) == 4
        once = lines.assign(amount=amount.where(~repeated, 0)).groupby(keys)["amount"].sum()
        assert _f32(once.reindex(d.index)).ne(d["dtot"]).sum() == 4
    # Without the P2 factors only households with no affected lines agree.
    plain = lines.assign(amount=_f32(lines["depan"])).groupby(keys)["amount"].sum()
    match = _f32(plain.reindex(d.index)).eq(d["dtot"])
    assert match.sum() == (2 if early else 3)
    assert match.eq(~d.index.isin(lines.loc[adjust].set_index(keys).index)).all()

    if early:
        # An independent check on the welfare indicator's denominator.
        members = _ecvma(wave, "ecvmaind_p1p2_en", columns=keys + ["visitor", "idchk"])
        contribution = np.where(members["idchk"].isin([3, 5]), 0.5, 1.0)
        size = (members.assign(n=contribution * members["visitor"].eq(0))
                .groupby(keys)["n"].sum().reindex(d.index))
        assert np.ceil(size).eq(d["hhsize"]).all()
        assert size.ne(d["hhsize"]).sum() == 467
    else:
        other = _ecvma_index(_ecvma(wave, file + "Men"), keys).reindex(d.index)
        for col in ("dtot", "dalim", "dnali", "hhsize", "eqadu", "hhweight"):
            assert other[col].eq(d[col]).all()
        size = d["hhsize"]
        assert size.mod(1).eq(0.5).sum() == 254
        for source, pc, ae in (("dtot", "dtet", "deqa"), ("dalim", "dalimt", "dalime"),
                               ("dnali", "dnalit", "dnalie")):
            assert _f32(d[source] / size).eq(other[pc]).all()
            assert _f32(d[source] / d["eqadu"]).eq(other[ae]).all()
    assert d.groupby("milieu")["deflator"].nunique().eq(1).all()
    spatial = _f32(_f32(d["dtot"] / size) / d["deflator"])
    assert spatial.eq(d["pcexp"]).all()
    assert d["deflator"].ne(1).sum() == (2951 if early else 2867)


@pytest.mark.parametrize("wave", ECVMA)
def test_ecvma_serves_each_amount_on_its_sample_key(wave, served):
    country = ll.Country("Niger")
    sample = country.sample().xs(wave, level="t")
    raw = _ecvma(wave)
    walk = country.updated_ids.get(wave, {})
    if wave == "2011-12":
        cover = _ecvma(wave, "ecvmamen_p1_en")
        assert len(sample) == len(cover) == 3968
        assert (cover["grappe"].astype(int) * 100 + cover["menage"]).eq(cover["hid"]).all()
        by_hh = _ecvma_index(cover, ["grappe", "menage"])
        both = by_hh.reindex(raw.set_index(["grappe", "menage"]).index)
        ids = both["hid"].astype(int).astype(str)
        cluster = raw["grappe"]
        pop = _ecvma_index(_ecvma(wave, "Ponderation_Poverty_31_05_2013_en"), "grappe")
        assert cluster.map(pop["hhweight_poverty"]).eq(raw["hhweight_poverty"]).all()
        weights = cover.set_index(cover["hid"].astype(int).astype(str))["hhweight"]
        assert np.count_nonzero(both["hhweight"].to_numpy() != raw["hhweight_poverty"].to_numpy()) == 3846
    else:
        assert len(sample) == 3617
        assert len(raw[["GRAPPE", "MENAGE"]].drop_duplicates()) == 3558
        cluster = raw["GRAPPE"]
        ids = (cluster.astype(int).astype(str) + "0" + raw["MENAGE"].astype(int).map("{:02d}".format)
               + raw["EXTENSION"].astype(int).astype(str))
        assert set(walk) <= set(ids) and len(walk) == 3529
        previous = (100 * cluster.astype(int) + raw["MENAGE"]).astype(str)
        linked = ids.isin(walk)
        assert ids[linked].map(walk).eq(previous[linked]).all()
        assert not raw.loc[linked, "EXTENSION"].eq(2).any()
        ids = ids.map(lambda i: walk.get(i, i))
        weights = raw.set_index(ids)["hhweight"]
    for col in ("weight", "panel_weight"):
        np.testing.assert_allclose(sample.reindex(weights.index)[col].to_numpy(float),
                                   weights.to_numpy(float) / weights.mean(), rtol=1e-12)
    assert ids.is_unique and len(ids) == ECVMA[wave] and ids.isin(sample.index).all()
    assert np.array_equal(sample.reindex(ids)["v"].to_numpy(), cluster.astype(int).astype(str).to_numpy())
    native = served("Niger").xs(wave, level="t").reset_index()
    assert set(native["Variable"]) == {"dtot", "dalim", "dnali", "pcexp"}
    for field, rows in native.groupby("Variable"):
        assert len(rows) == len(raw)
        on_key = _ecvma_index(rows, "i").reindex(ids)
        assert np.array_equal(on_key["v"].to_numpy(), sample.reindex(ids)["v"].to_numpy())
        for col, src in (("Consumption", field), ("HouseholdSize", "hhsize")):
            assert np.array_equal(on_key[col].to_numpy(float), raw[src].to_numpy(float))
        assert set(rows["Currency"]) == {"XOF"} and set(rows["Period"]) == {"year"}
        assert set(rows["Basis"]) == ({"per capita"} if field == "pcexp" else {"household"})
        if field == "dnali":
            assert rows["Prices"].isna().all()
        else:
            expected = "spatially and temporally adjusted" if field == "pcexp" else "temporally adjusted"
            assert set(rows["Prices"]) == {expected}
        if field != "dnali" and wave == "2011-12":
            assert set(rows["PriceBase"]) == {"July/September"}
        else:
            assert rows["PriceBase"].isna().all()
    one = country.consumption(waves=[wave])
    pd.testing.assert_frame_equal(one.sort_index(), served("Niger").xs(
        wave, level="t", drop_level=False).sort_index(), check_exact=True)
    h = country.consumption(waves=[wave], harmonised=True)
    assert h.empty and set(h.attrs[K.ATTRS_KEY]["Niger"]) == {wave}
    assert h.attrs[K.ATTRS_KEY]["Niger"][wave]["not_served"]["no_eligible_total"] == len(raw)


def test_ecvma_panel_requires_a_crosswalk_link(served):
    """One unlinked split-off carries the same i as an unrelated early household."""
    totals = served("Niger").xs("dtot", level="Variable")
    first = set(totals.xs("2011-12", level="t").index.get_level_values("i"))
    later = set(totals.xs("2014-15", level="t").index.get_level_values("i"))
    targets = set(ll.Country("Niger").updated_ids["2014-15"].values())
    assert targets <= later and len(targets) == 3529
    assert len(first & later) == 3432
    assert len(first & targets) == 3431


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
    niger = df.xs("Niger", level="country")
    expected = {"2018-19": 6024, "2021-22": 6622}
    if not harmonised:
        expected = {**{w: 3 * n for w, n in expected.items()}, **{w: 4 * n for w, n in ECVMA.items()}}
    assert niger.groupby(level="t").size().to_dict() == expected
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
    df = ll.Feature("consumption")(["Mali", "Niger"], harmonised=harmonised, waves=EHCVM_WAVES["Niger"])
    assert set(df.index.get_level_values("country")) == {"Mali", "Niger"}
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
