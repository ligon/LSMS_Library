"""Ethiopia W1 §12 Q3 harvest rows -- GH #1570.

Ruling (@ligon, 2026-10-23, PR #1257 item 1): "W1 tree crops: serve them as new
rows.  Harvest comes from §12 Q3 and the sale from Q6-Q8.  Rows are keyed to the
crop's §4 field where it is unique and stamped with the window derivation."

A §12 line on exactly one §4 field of its (household, holder, crop), with no §9
line of the (holder, crop), that records Q3, gets a row of its own on that field,
``Quantity`` = Q3 (kg, past 12 months), stamped
``Ethiopia::crop_production::sect12-q3-harvest``.  Ruling @ligon 2026-12-11, R31
(a), item (iv): a line that is not a sale takes its sale from Q6-Q8 (a recorded
No is 0 sold); a sale's GH #1457 Farm-level row is removed and its cells move
onto that row ("No sale is ever served on two rows"); a sale with Q3 blank keeps
its Farm-level row.  Every other line is held, in exactly one class, and counted.

Tiers: synthetic and config tests need no data; ``requires_s3`` tests read the raw
W1 files (in process: the build-time warning fires only in ``make``'s subprocess)
and the served table.
"""
from __future__ import annotations

import importlib.util
import sys
import warnings

import numpy as np
import pandas as pd
import pytest

from lsms_library.paths import countries_root

ROOT = countries_root() / "Ethiopia"
KEY = "Ethiopia::crop_production::sect12-q3-harvest"
SALE = "Ethiopia::crop_production::sect12-sale-period"
#: A row whose harvest is Q3 and whose sale columns §12 filled carries both keys.
BOTH = KEY + "+" + SALE


def _keyed(frame, key=KEY):
    """Rows whose ``Derivation`` names ``key`` (it may share the cell with another)."""
    return frame[frame["Derivation"].astype("string").str.contains(key, regex=False)
                 .fillna(False).to_numpy()]


@pytest.fixture(scope="module")
def eth():
    """Import ``Ethiopia/_/ethiopia.py`` as a module, wherever the tree is."""
    path = ROOT / "_" / "ethiopia.py"
    sys.path.insert(0, str(path.parent))
    try:
        spec = importlib.util.spec_from_file_location("ethiopia_1570_test", path)
        mod = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(mod)
    finally:
        sys.path.remove(str(path.parent))
    return mod


# ---------------------------------------------------------------------------
# Synthetic: one holder per class
# ---------------------------------------------------------------------------

COLMAP = dict(
    hhid="household_id", holder_id="holder_id", parcel_id="parcel_id",
    field_id="field_id", crop_code="crop_code", quantity="qty",
    pl_crop_code="crop_code", pl_month="pmonth",
    s_crop_code="crop_code", s_sold_flag="sold", s_qty="sqty", s_value="sval",
    s12_crop_code="crop_code", s12_sold_flag="q06", s12_qty="q07",
    s12_value="q08", s12_harvest="q03",
)
NAN = np.nan


def _harvest():
    rows = [  # household, holder, parcel, field, crop code, kg
        ("HH1", "H1", 1, 1, 7, 50.0),    # teff on H1's first field
        ("HSP", "HSP", 1, 1, 72, 4.0),   # coffee in §9 too       -> s9_partner
        ("HUN", "HUN", 1, 1, NAN, 1.0),  # a §9 line with no crop -> conflicting (a)
        ("HGB", "HGB", 1, 1, 56, 2.0),   # kale in §9; spinach in §12 -> conflicting (b)
    ]
    return pd.DataFrame(rows, columns=["household_id", "holder_id", "parcel_id",
                                       "field_id", "crop_code", "qty"])


def _planting():
    rows = [  # household, holder, parcel, field, crop code, planting month
        ("HH1", "H1", 1, 1, 7, 6),
        ("HH1", "H1", 1, 2, 72, 5),      # coffee: H1's one field  -> served
        ("HZ", "HZ", 1, 1, 42, 4),       # banana, Q3 = 0          -> served (0 kg)
        ("HS", "HS", 1, 1, 46, 3),       # mango on two fields     -> several_s4_fields
        ("HS", "HS", 1, 2, 46, 3),
        ("HSP", "HSP", 1, 1, 72, 2),
        ("HUN", "HUN", 1, 2, 74, 2),
        ("HGB", "HGB", 1, 2, 69, 2),
        ("HFL", "HFL", 1, 1, 71, 1),     # chat, sold, Q3 6 kg     -> served_sale (moved)
        ("HFB", "HFB", 1, 1, 71, 1),     # chat, sold, Q3 blank    -> sale_at_farm_level
        ("HNQ", "HNQ", 1, 1, 76, 1),     # sugar cane, Q3 blank    -> no_q3
        ("HC", "HC", 1, 1, 84, 1),       # in §11 too              -> collides_s11
        ("HR", "HR", 1, 1, 64, 1),       # two §12 lines           -> repeated
    ]
    return pd.DataFrame(rows, columns=["household_id", "holder_id", "parcel_id",
                                       "field_id", "crop_code", "pmonth"])


def _sale11():
    return pd.DataFrame([("H1", 7, 1, 20.0, 100.0), ("HC", 84, 1, 1.0, 5.0)],
                        columns=["holder_id", "crop_code", "sold", "sqty", "sval"]
                        ).assign(household_id=lambda d: "H" + d["holder_id"].str[1:])


def _sale12():
    rows = [  # holder, code, Q3 kg, Q6 sold?, Q7 kg sold, Q8 Birr
        ("H1", 72, 30.0, 2, NAN, NAN),
        ("HZ", 42, 0.0, 2, NAN, NAN),
        ("HS", 46, 12.0, 2, NAN, NAN),
        ("HSP", 72, 8.0, 2, NAN, NAN),
        ("HUN", 74, 9.0, 2, NAN, NAN),
        ("HGB", 69, 3.0, 2, NAN, NAN),
        ("HFL", 71, 6.0, 1, 2.0, 40.0),
        ("HFB", 71, NAN, 1, NAN, 30.0),
        ("HNQ", 76, NAN, 2, NAN, NAN),
        ("HC", 84, 5.0, 2, NAN, NAN),
        ("HR", 64, 1.0, 2, NAN, NAN),
        ("HR", 64, 2.0, 2, NAN, NAN),
        ("HX", 80, 7.0, 2, NAN, NAN),    # no §4 line at all     -> no_s4_field
        ("", NAN, NAN, NAN, NAN, NAN),   # blank roster line     -> placeholder
    ]
    f = pd.DataFrame(rows, columns=["holder_id", "crop_code", "q03", "q06", "q07", "q08"])
    hh = {"H1": "HH1"}
    return f.assign(household_id=f["holder_id"].map(lambda h: hh.get(h, h)))


EXPECTED = {"placeholder": 1, "repeated": 2, "collides_s11": 1, "no_s4_field": 1,
            "several_s4_fields": 1, "s9_partner": 1, "conflicting_crop": 2,
            "sale_at_farm_level": 1, "no_q3": 1, "served_sale": 1, "served": 2}


def _crop_map(eth):
    return eth._eth_crop_label_map_for_wave("2011-12")


def _lines(eth):
    h = _harvest()
    return eth._sect12_harvest_lines("2011-12", _sale12(), _planting(),
                                     eth._s9_crop_keys(h, COLMAP), COLMAP, _crop_map(eth),
                                     sale=_sale11())


def _build(eth, harvest_pass=True):
    colmap = dict(COLMAP) if harvest_pass else {k: v for k, v in COLMAP.items()
                                                if k != "s12_harvest"}
    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        df = eth.crop_production_for_wave("2011-12", _harvest(), _planting(), _sale11(),
                                          colmap, sale12=_sale12())
    return df, [w for w in caught if w.category.__name__ == "Sect12HarvestWarning"]


def test_every_line_lands_in_exactly_one_class(eth):
    lines = _lines(eth)
    assert len(lines) == len(_sale12())
    assert set(lines["class"]) <= set(eth.SECT12_HARVEST_CLASSES)
    assert lines["class"].value_counts().to_dict() == EXPECTED
    by = dict(zip(lines["_holder"].fillna(""), lines["class"]))
    assert by["H1"] == by["HZ"] == "served"
    assert by["HUN"] == by["HGB"] == "conflicting_crop"
    assert by["HFL"] == "served_sale" and by["HNQ"] == "no_q3"
    assert by["HFB"] == "sale_at_farm_level"


def test_a_code_the_s9_labels_do_not_name_does_not_identify_its_crop(eth):
    h = _harvest().assign(crop_code=[7, 72, 90, 56])
    labels = pd.Series(["TEFF", "COFFEE", 90.0, "KALE"], dtype=object)
    keys = eth._s9_crop_keys(h, COLMAP, labels)
    assert keys["_identified"].tolist() == [True, True, False, True]
    assert eth._s9_crop_keys(h, COLMAP)["_identified"].all()


def _moved_carrier(frame):
    flat = frame.reset_index()
    return flat[(flat["production_obs"] == "reported:s12:HFL:71").to_numpy()]


def test_served_lines_become_field_rows_and_nothing_else_moves(eth):
    with_rows, msgs = _build(eth)
    without, none = _build(eth, harvest_pass=False)
    assert len(msgs) == 1 and none == []
    # The one sale that records Q3 leaves its Farm-level row (R31(iv)); nothing else goes.
    gone = without.index.difference(with_rows.index)
    assert [(k[2], k[5]) for k in gone] == [("Farm-level", "reported:s12:HFL:71")]
    new = with_rows.loc[with_rows.index.difference(without.index)]
    assert len(with_rows) == len(without) - 1 + EXPECTED["served"] + EXPECTED["served_sale"]
    kept = without.index.difference(gone)
    pd.testing.assert_frame_equal(with_rows.loc[kept], without.loc[kept])
    flat = new.reset_index()
    flat = flat[flat["production_obs"] != "reported:s12:HFL:71"]
    assert sorted(flat["plot_id"]) == ["H1_1_2", "HZ_1_1"]
    assert (flat["u"] == "Kg").all()
    assert sorted(flat["production_obs"]) == ["reported:s12:H1:72", "reported:s12:HZ:42"]
    assert sorted(flat["Quantity"].astype(float)) == [0.0, 30.0]
    # Both lines record Q6 = No with Q7/Q8 blank: a sale of 0, read as a §9 row §12
    # fills reads it, and stamped with §12's sale key beside the harvest key
    # (ruling @ligon 2026-12-11, R31(iv) (a)).
    assert (flat["Derivation"] == BOTH).all()
    assert (flat["Quantity_sold"].astype(float) == 0).all()
    assert (flat["Value_sold"].astype(float) == 0).all()
    assert flat[["Unit_sold", "harvest_month"]].isna().all().all()
    # The §4 join a §9 row uses: H1's coffee field records code 5, HZ's banana code 4.
    want = eth._greg_month(pd.Series([5, 4])).astype("Int64").tolist()
    got = flat.set_index("production_obs").loc[["reported:s12:H1:72", "reported:s12:HZ:42"],
                                                "planting_month"].tolist()
    assert got == want


def test_a_sale_with_q3_moves_onto_its_field_row(eth):
    """R31(iv): the sale and the harvest are one row, on the field; the Farm-level row
    is gone and its sale cells are on the field row unchanged."""
    df, _ = _build(eth)
    without, _ = _build(eth, harvest_pass=False)
    chat, carrier = _moved_carrier(df), _moved_carrier(without)
    assert chat["plot_id"].tolist() == ["HFL_1_1"] and carrier["plot_id"].tolist() == ["Farm-level"]
    assert chat["u"].tolist() == ["Kg"] and chat["Quantity"].tolist() == [6.0]
    for c in ("Quantity_sold", "Value_sold", "Unit_sold"):
        assert chat[c].tolist() == carrier[c].tolist(), c
    assert chat["Value_sold"].tolist() == [40.0] and chat["Unit_sold"].tolist() == ["Kg"]
    assert carrier["Derivation"].tolist() == [SALE] and chat["Derivation"].tolist() == [BOTH]
    # Sold totals do not move.
    for c in ("Quantity_sold", "Value_sold"):
        assert df[c].astype(float).sum() == without[c].astype(float).sum(), c


def test_a_sale_without_q3_keeps_its_farm_level_row(eth):
    df, _ = _build(eth)
    flat = df.reset_index()
    chat = flat[flat["production_obs"] == "reported:s12:HFB:71"]
    assert chat["plot_id"].tolist() == ["Farm-level"]
    assert chat["Quantity"].isna().all() and chat["Value_sold"].tolist() == [30.0]
    assert chat["Derivation"].tolist() == [SALE]


def test_a_sale_is_never_on_two_rows(eth):
    flat = _build(eth)[0].reset_index()
    s12 = flat[flat["production_obs"].str.startswith("reported:s12:")
               & (flat["Quantity_sold"].notna() | flat["Value_sold"].notna())]
    assert not s12["production_obs"].duplicated().any()


def test_a_sale_to_move_with_no_farm_level_row_is_refused(eth):
    lines = _lines(eth)
    with pytest.raises(AssertionError, match="Farm-level rows removed"):
        eth._sect12_harvest_rows("2011-12", lines, _crop_map(eth), set(), moved_sales=None)


def test_the_warning_counts_every_class(eth):
    _, msgs = _build(eth)
    m = str(msgs[0].message)
    assert f"read {len(_sale12())} §12 lines" in m and "served 3 rows" in m
    assert "2 not a sale" in m and "1 sales moved" in m
    for k in eth.SECT12_HARVEST_CLASSES:
        if k not in eth.SECT12_HARVEST_SERVED:
            assert f"{k} {EXPECTED[k]}/" in m, k
    assert issubclass(msgs[0].category, eth.Sect12SaleWarning)


def test_no_planting_file_is_refused(eth):
    with pytest.raises(ValueError, match="§4 field"):
        eth.crop_production_for_wave("2011-12", _harvest(), None, _sale11(), COLMAP,
                                     sale12=_sale12())


def test_the_row_sale_is_the_section_9_convention(eth):
    """Q6 = No with Q7/Q8 blank is 0 sold, stamped with §12's sale key; a blank Q6 or
    a Yes with nothing recorded fills nothing and keeps the harvest key alone."""
    row = eth.derive_sect12_sale([2, NAN, 1], [NAN, NAN, NAN], [NAN, NAN, NAN])
    got = eth._sect12_q3_row_sale(row)
    assert got["Quantity_sold"].tolist()[0] == 0 and got["Value_sold"].tolist()[0] == 0
    assert got[["Quantity_sold", "Value_sold"]].iloc[1:].isna().all().all()
    assert got["Unit_sold"].isna().all()
    assert got["Derivation"].tolist() == [BOTH, KEY, KEY]
    assert eth.SECT12_SALE_DERIVATION == SALE


def test_derive_is_the_identity(eth):
    out = eth.derive_sect12_q3_harvest([0, 7.5, None])
    assert out["Quantity"].tolist()[:2] == [0.0, 7.5] and pd.isna(out["Quantity"].iloc[2])


# ---------------------------------------------------------------------------
# Config
# ---------------------------------------------------------------------------

def _w1_colmap():
    src = (ROOT / "2011-12" / "_" / "crop_production.py").read_text()
    ns = {}
    exec(src[src.index("colmap = dict("):src.index("df = crop_production_for_wave")], ns)
    return ns["colmap"]


def test_inputs_sources_agree_with_the_w1_script(eth):
    cm, src = _w1_colmap(), eth.SECT12_HARVEST_SOURCES["2011-12"]
    for k, v in src.items():
        if k in cm:
            assert cm[k] == v, k
    assert cm["s12_harvest"] == "ph_s12q03"
    script = (ROOT / "2011-12" / "_" / "crop_production.py").read_text()
    assert "harvest_crop_labels=" in script
    for f in ("s12", "s4", "s9", "s11"):
        assert src[f] in script, f
    assert set(eth.SECT12_HARVEST_SOURCES) == {"2011-12"}


def test_only_w1_runs_the_harvest_pass():
    for wave in ("2013-14", "2015-16", "2018-19", "2021-22"):
        assert "s12_harvest" not in (ROOT / wave / "_" / "crop_production.py").read_text(), wave


def test_the_derivation_is_registered_and_resolves(eth):
    from lsms_library.derivations import derivation_records
    rec = derivation_records("Ethiopia")[KEY]
    assert rec.waves == ["2011-12"] and rec.columns == ["Quantity"]
    assert rec.resolve().__name__ == "derive_sect12_q3_harvest"
    assert rec.resolve("inputs").__name__ == "inputs_sect12_q3_harvest"


# ---------------------------------------------------------------------------
# Real data
# ---------------------------------------------------------------------------

#: Measured 2026-12-09 (lines / positive-Q3 lines), cold, base a5dd9448d; the sales
#: split 2026-12-11 (R31(iv)): 805 record Q3 and move, 12 have Q3 blank and stay.
REAL = {"placeholder": (873, 0), "repeated": (0, 0), "collides_s11": (0, 0),
        "no_s4_field": (400, 335), "several_s4_fields": (2428, 2280),
        "s9_partner": (431, 406), "conflicting_crop": (61, 56),
        "sale_at_farm_level": (12, 0), "no_q3": (444, 0), "served_sale": (805, 805),
        "served": (2418, 2344)}


@pytest.fixture(scope="module")
def real_lines(eth):
    from lsms_library.local_tools import get_dataframe
    src = eth.SECT12_HARVEST_SOURCES["2011-12"]
    data = ROOT / "2011-12" / "Data"
    g = lambda f, cc=False: get_dataframe(str(data / f), convert_categoricals=cc)
    s9 = g(src["s9"])
    labels = g(src["s9"], True)[src["crop_code"]]
    rep = s9.duplicated(keep="first").to_numpy()
    return eth._sect12_harvest_lines(
        "2011-12", g(src["s12"]), g(src["s4"]), eth._s9_crop_keys(s9[~rep], src, labels[~rep]),
        src, _crop_map(eth), sale=g(src["s11"]))


@pytest.mark.requires_s3
def test_real_classes_partition_the_w1_lines(real_lines):
    tally = {k: (int((real_lines["class"] == k).sum()),
                 int(((real_lines["class"] == k) & (real_lines["Quantity"] > 0).fillna(False)).sum()))
             for k in REAL}
    assert tally == REAL, tally
    assert sum(v[0] for v in tally.values()) == len(real_lines) == 7872


@pytest.fixture(scope="module")
def w1():
    from lsms_library import Country
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        return Country("Ethiopia").crop_production(waves=["2011-12"])


def _obs(lines):
    return "reported:s12:" + lines["_holder"] + ":" + lines["_code"].astype("string")


#: GH #1959 (d): moved W1 sales with Q7 = 0 recorded beside a positive Q8.
Q7_ZERO_MOVED = 1


@pytest.mark.requires_s3
def test_the_served_rows_are_the_served_lines(w1, real_lines):
    stamped = _keyed(w1).reset_index()
    assert len(stamped) == REAL["served"][0] + REAL["served_sale"][0]
    assert (stamped["u"] == "Kg").all() and (stamped["plot_id"] != "Farm-level").all()
    served = real_lines[real_lines["class"].isin(["served", "served_sale"]).to_numpy()]
    assert set(zip(stamped["production_obs"], stamped["plot_id"])) == set(
        zip(_obs(served), served["plot_id"]))
    moved = stamped["production_obs"].isin(_obs(real_lines[real_lines["class"] == "served_sale"]))
    assert int(moved.sum()) == REAL["served_sale"][0]
    # R31(iv) (a): of the non-sale rows, the 2,397 recorded Q6 = No lines are 0 sold,
    # with §12's sale key; the other 21 (Q6 blank 17, Yes with Q7/Q8 blank 4) fill nothing.
    rest = stamped[~moved.to_numpy()]
    zero = rest["Derivation"] == BOTH
    assert int(zero.sum()) == 2397 and (rest.loc[~zero, "Derivation"] == KEY).all()
    assert (rest.loc[zero, ["Quantity_sold", "Value_sold"]].astype(float) == 0).all().all()
    assert rest.loc[~zero, ["Quantity_sold", "Value_sold"]].isna().all().all()
    assert rest["Unit_sold"].isna().all()
    # The moved sales: every one a sale, with the §12 sale key beside the harvest key.
    sales = stamped[moved.to_numpy()]
    # GH #1959 (d): a moved sale whose Q7 is a recorded 0 beside a positive Q8 is 0 kg,
    # and says so with its own key.
    q7z = sales["Derivation"] == "+".join(sorted(
        [KEY, SALE, "Ethiopia::crop_production::sect12-q7-zero-sold"]))
    assert ((sales["Derivation"] == BOTH) | q7z).all() and int(q7z.sum()) == Q7_ZERO_MOVED
    assert (sales.loc[q7z, "Quantity_sold"].astype(float) == 0).all()
    assert (sales.loc[q7z, "Unit_sold"] == "Kg").all()
    assert (sales["Quantity_sold"].notna() | sales["Value_sold"].notna()).all()
    assert w1.attrs["derivations"]["Ethiopia"][KEY]["rows"] == len(stamped)


@pytest.mark.requires_s3
def test_no_w1_section_12_sale_is_on_two_rows(w1, real_lines):
    """R31(iv): "No sale is ever served on two rows" -- a moved sale has no Farm-level
    row left, and the 12 sales with Q3 blank keep theirs."""
    flat = w1.reset_index()
    s12 = flat[flat["production_obs"].str.startswith("reported:s12:").to_numpy()]
    assert not s12["production_obs"].duplicated().any()
    farm = set(s12.loc[s12["plot_id"] == "Farm-level", "production_obs"])
    assert not farm & set(_obs(real_lines[real_lines["class"] == "served_sale"]))
    assert set(_obs(real_lines[real_lines["class"] == "sale_at_farm_level"])) <= farm


@pytest.mark.requires_s3
def test_derivation_inputs_join_one_to_one(w1):
    from lsms_library import Country
    raw = Country("Ethiopia").derivation_inputs(KEY, wave="2011-12")
    assert list(raw.index.names) == ["t", "i", "j"]
    assert {"holder_id", "crop_code", "ph_s12q03", "ph_s12q06", "parcel_id", "field_id",
            "plot_id"} <= set(raw.columns)
    served = _keyed(w1).reset_index()
    m = served.merge(raw.reset_index(), on=["t", "i", "j", "plot_id"], how="outer",
                     indicator=True, validate="one_to_one")
    assert (m["_merge"] == "both").all(), m["_merge"].value_counts()
    assert (m["Quantity"].astype(float).to_numpy()
            == pd.to_numeric(m["ph_s12q03"]).astype(float).to_numpy()).all()
