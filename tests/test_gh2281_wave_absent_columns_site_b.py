"""Wave-grain evidenced absent_columns.yml entries disarm Site B for listed cells only (issue 2281)."""
from __future__ import annotations

import warnings

import pandas as pd
import pytest

import lsms_library as ll
from lsms_library import absent_columns as A
from lsms_library.null_read_audit import (
    NullReadError,
    NullReadWarning,
    _clear_null_read_reports,
    null_read_reports,
)
from lsms_library.paths import countries_root, data_root


NAME = "Niger"
W_EARLY, W_MID, W_LATE = "2011-12", "2014-15", "2018-19"


@pytest.fixture(autouse=True)
def _clean_null_ledger():
    _clear_null_read_reports()
    yield
    _clear_null_read_reports()


@pytest.fixture
def synthetic_wave_absent(tmp_path, monkeypatch):
    conf = tmp_path / "countries"
    data = tmp_path / "data"
    own = conf / NAME
    (own / "_").mkdir(parents=True)
    (own / "_/data_scheme.yml").write_text(
        f"Country: {NAME}\n"
        f"Waves: ['{W_EARLY}', '{W_MID}', '{W_LATE}']\n"
        "Data Scheme:\n"
        "  cluster_features:\n"
        "    index: (t, v)\n"
        "    Region: str\n"
        "    Latitude: float\n"
        "    Longitude: float\n"
        "  plot_features:\n"
        "    index: (t, i, plot_id)\n"
        "    Area: float\n"
        "    Tenure: str\n"
        "    SoilFertility: str\n"
        "    materialize: make\n"
    )
    (own / "_/Makefile").write_text(
        "../%/plot_features.parquet: ../%/plot_features.py\n"
        "\tcd $(@D) && $(PYTHON) ./plot_features.py\n"
    )
    for w in (W_EARLY, W_MID, W_LATE):
        for sub in ("_", "Data"):
            (own / w / sub).mkdir(parents=True)
        (own / w / "Data/cf.csv").write_text("v,reg,lat,lon\n1,Dosso,13.0,3.2\n2,Maradi,13.5,7.1\n")
        cf_vars = "    Region: reg\n" + ("" if w == W_MID else "    Latitude: lat\n    Longitude: lon\n")
        (own / w / "_/data_info.yml").write_text(
            f"Wave: '{w}'\n"
            "cluster_features:\n"
            "  file: cf.csv\n"
            "  idxvars:\n"
            "    v: v\n"
            "  myvars:\n"
            + cf_vars
        )
        fertility = ", 'SoilFertility': ['Good', 'Poor']" if w == W_LATE else ""
        (own / w / "_/plot_features.py").write_text(
            "import pandas as pd\n"
            "from lsms_library.local_tools import to_parquet\n"
            f"df = pd.DataFrame({{'t': ['{w}', '{w}'], 'i': ['h1', 'h2'], 'plot_id': ['1_1', '1_1'], "
            f"'Area': [1.0, 2.0], 'Tenure': ['owned', 'owned']{fertility}}}).set_index(['t', 'i', 'plot_id'])\n"
            "to_parquet(df, 'plot_features.parquet')\n"
        )

    monkeypatch.setenv("LSMS_COUNTRIES_ROOT", str(conf))
    monkeypatch.setenv("LSMS_DATA_DIR", str(data))
    monkeypatch.setenv("LSMS_ALLOW_INTREE_SOURCES", "1")
    monkeypatch.setenv("LSMS_BUILD_BACKEND", "dvc")
    monkeypatch.setenv("LSMS_BUILD_WORKERS", "1")
    monkeypatch.setenv("LSMS_SKIP_AUTH", "1")
    monkeypatch.delenv("LSMS_READ_STRICT", raising=False)
    A._load_records.cache_clear()
    countries_root.cache_clear()
    data_root.cache_clear()
    yield own
    A._load_records.cache_clear()
    countries_root.cache_clear()
    data_root.cache_clear()


EVIDENCED_YML = f"""absent_columns:
  - table: plot_features
    waves: ['{W_EARLY}', '{W_MID}']
    columns: [SoilFertility]
    status: not-asked
    evidence: ECVMA Section 1 questionnaires omit soil fertility (asked in EHCVM s16aq20).
    reason: Neither ECVMA agriculture questionnaire asks parcel soil fertility.
  - table: cluster_features
    waves: ['{W_MID}']
    columns: [Latitude, Longitude]
    status: asked-not-distributed
    evidence: Section 0B item 21 withheld from ECVMA2_MS00P1.dta; no geovars file in WB 2676.
    reason: ECVMA 2014-15 withholds coordinates and ships no EA offsets file.
"""


def test_ecvma_keeps_the_emitted_soil_column_in_place(synthetic_wave_absent, monkeypatch):
    """GH #1944 and #2187. The actual producers already emit this field."""
    root = synthetic_wave_absent
    (root / "_/absent_columns.yml").write_text(EVIDENCED_YML)
    monkeypatch.setenv("LSMS_READ_STRICT", "1")
    for wave in (W_EARLY, W_MID, W_LATE):
        script = root / wave / "_/plot_features.py"
        source = script.read_text()
        if wave != W_LATE:
            source = source.replace(
                "'Tenure':", "'SoilFertility': pd.array([None, None], dtype='string'), 'Tenure':")
        else:
            source = source.replace(
                "'Tenure': ['owned', 'owned'], 'SoilFertility': ['Good', 'Poor']",
                "'SoilFertility': ['Good', 'Poor'], 'Tenure': ['owned', 'owned']")
        script.write_text(source)

    def read(waves=None):
        return ll.Country(NAME, preload_panel_ids=False).plot_features(waves=waves)

    early = read([W_EARLY, W_MID])
    assert list(early) == ["Area", "SoilFertility", "Tenure"]
    assert early.SoilFertility.isna().all()
    whole = read()
    dates = whole.index.get_level_values("t")
    assert whole.SoilFertility.dropna().tolist() == ["Good", "Poor"]
    for requested in ([W_EARLY], [W_MID], [W_EARLY, W_MID]):
        expected = whole[dates.isin(requested)]
        pd.testing.assert_frame_equal(read(requested), expected)
        pd.testing.assert_frame_equal(early[early.index.get_level_values("t").isin(requested)], expected)


def test_evidenced_absent_columns_suppress_site_b_and_pass_read_strict_for_all_and_subset_waves(
        synthetic_wave_absent, monkeypatch):
    (synthetic_wave_absent / "_/absent_columns.yml").write_text(EVIDENCED_YML)
    monkeypatch.setenv("LSMS_READ_STRICT", "1")

    for waves in ([W_EARLY, W_MID], None, [W_LATE]):
        with warnings.catch_warnings(record=True) as seen:
            warnings.simplefilter("always")
            pf = ll.Country(NAME, preload_panel_ids=False).plot_features(waves=waves)
        assert not [w for w in seen if issubclass(w.category, NullReadWarning)]
        assert "SoilFertility" in pf.columns

    for waves in ([W_MID], None, [W_EARLY, W_MID]):
        with warnings.catch_warnings(record=True) as seen:
            warnings.simplefilter("always")
            cf = ll.Country(NAME, preload_panel_ids=False).cluster_features(waves=waves)
        assert not [w for w in seen if issubclass(w.category, NullReadWarning)]
        assert {"Latitude", "Longitude"} <= set(cf.columns)

    assert null_read_reports(country=NAME) == []


def test_unlisted_wave_or_column_still_fires_site_b_and_strict_raises(
        synthetic_wave_absent, monkeypatch):
    (synthetic_wave_absent / "_/absent_columns.yml").write_text(EVIDENCED_YML)
    # Break SoilFertility in the EHCVM wave (W_LATE), which is NOT listed absent.
    (synthetic_wave_absent / W_LATE / "_/plot_features.py").write_text(
        "import pandas as pd\n"
        "from lsms_library.local_tools import to_parquet\n"
        f"df = pd.DataFrame({{'t': ['{W_LATE}'], 'i': ['h1'], 'plot_id': ['1_1'], "
        "'Area': [1.0], 'Tenure': ['owned'], 'SoilFertility': [None]}).set_index(['t', 'i', 'plot_id'])\n"
        "to_parquet(df, 'plot_features.parquet')\n"
    )
    monkeypatch.setenv("LSMS_READ_STRICT", "1")
    with pytest.raises(NullReadError, match="SoilFertility"):
        ll.Country(NAME, preload_panel_ids=False).plot_features()
    with pytest.raises(NullReadError, match=r"SoilFertility.*\[2018-19\]") as exc_info:
        ll.Country(NAME, preload_panel_ids=False).plot_features(waves=[W_EARLY, W_LATE])
    assert W_EARLY not in str(exc_info.value)


def test_arrival_in_listed_wave_emits_absent_column_arrived_warning(synthetic_wave_absent):
    (synthetic_wave_absent / "_/absent_columns.yml").write_text(EVIDENCED_YML)
    # Suppose 2014-15 later wires Latitude/Longitude.
    (synthetic_wave_absent / W_MID / "_/data_info.yml").write_text(
        f"Wave: '{W_MID}'\n"
        "cluster_features:\n"
        "  file: cf.csv\n"
        "  idxvars:\n"
        "    v: v\n"
        "  myvars:\n"
        "    Region: reg\n"
        "    Latitude: lat\n"
        "    Longitude: lon\n"
    )
    with warnings.catch_warnings(record=True) as seen:
        warnings.simplefilter("always")
        ll.Country(NAME, preload_panel_ids=False).cluster_features()
    arrived = [str(w.message) for w in seen if issubclass(w.category, A.AbsentColumnArrivedWarning)]
    assert len(arrived) == 1 and "['Latitude', 'Longitude']" in arrived[0]


@pytest.mark.parametrize("bad_yml, match", [
    (
        f"absent_columns:\n  - table: cluster_features\n    waves: ['{W_MID}']\n"
        "    columns: [Latitude]\n    status: not-asked\n    reason: missing evidence\n",
        "together",
    ),
    (
        f"absent_columns:\n  - table: cluster_features\n    waves: ['{W_MID}']\n"
        "    columns: [Latitude]\n    evidence: qnr p.1\n    reason: missing status\n",
        "together",
    ),
    (
        f"absent_columns:\n  - table: cluster_features\n    waves: ['{W_MID}']\n"
        "    columns: [Latitude]\n    status: maybe\n    evidence: qnr p.1\n    reason: bad status\n",
        "status",
    ),
    (
        f"absent_columns:\n  - table: cluster_features\n    waves: ['{W_MID}']\n"
        "    columns: [Latitude]\n    status: not-asked\n    evidence: '   '\n    reason: blank evidence\n",
        "evidence",
    ),
])
def test_malformed_status_or_evidence_is_refused(synthetic_wave_absent, bad_yml, match):
    (synthetic_wave_absent / "_/absent_columns.yml").write_text(bad_yml)
    with pytest.raises(A.AbsentColumnConfigError, match=match):
        ll.Country(NAME, preload_panel_ids=False).cluster_features()


def test_shipped_niger_absent_columns_entries_are_evidenced():
    pf = A.site_b_absent_columns("Niger", "plot_features")
    assert set(pf) == {"2011-12", "2014-15"}
    for w in ("2011-12", "2014-15"):
        assert pf[w]["SoilFertility"]["status"] == "not-asked"
        assert pf[w]["SoilFertility"]["evidence"]
    cf = A.site_b_absent_columns("Niger", "cluster_features")
    assert set(cf) == {"2014-15"}
    for col in ("Latitude", "Longitude"):
        assert cf["2014-15"][col]["status"] == "asked-not-distributed"
        assert cf["2014-15"][col]["evidence"]
    # Albania's script-absence entries carry no Site-B status and remain loud at Site B.
    assert A.site_b_absent_columns("Albania", "sample") == {}
