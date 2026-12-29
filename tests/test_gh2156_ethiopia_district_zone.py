"""GH #2156 (ruling A3, 2026-12-21): Ethiopia ``cluster_features.District`` is
the ESS zone keyed by its Region, ``'RRZZ'``.

The cover's ``saq02`` ("Zone Code") is numbered within its Region (``saq01``):
17 / 19 / 19 / 20 / 20 zone codes occur in more than one region (W1-W5), and
the bare code drifted between '1' (W1-W3) and '01' (W4/W5).  The served
District is now the two codes, two digits each, which is the first four
characters of the EA id.  See Ethiopia/_/CONTENTS.org, "District is the zone,
keyed by its Region (GH #2156)".
"""
import sys
import warnings

import pandas as pd
import pytest

from lsms_library.paths import countries_root

sys.path.insert(0, str(countries_root() / "Ethiopia" / "_"))
import ethiopia as eth  # noqa: E402

WAVES = ["2011-12", "2013-14", "2015-16", "2018-19", "2021-22"]


# ---------------------------------------------------------------------------
# data-free
# ---------------------------------------------------------------------------

def test_zone_key_pads_both_codes():
    got = eth.zone_key(pd.Series([1, 4, 14, 7]), pd.Series([1, 12, 3, None]))
    assert got.iloc[:3].tolist() == ["0101", "0412", "1403"]
    assert pd.isna(got.iloc[3])
    assert str(got.dtype) == "string"


def test_zone_key_reads_w4_w5_padded_strings_as_codes():
    assert eth.zone_key(pd.Series([3, 3]), pd.Series(["01", "1"])).tolist() == ["0301", "0301"]


@pytest.mark.parametrize("bad", [100, 1.5, -1])
def test_zone_key_refuses_a_code_it_cannot_pad(bad):
    with pytest.raises(ValueError, match="whole number in 0-99"):
        eth.zone_key(pd.Series([1]), pd.Series([bad]))


def _frame(rows):
    df = pd.DataFrame(rows, columns=["t", "v", "i", "Region", "District"])
    return df.set_index(["t", "v", "i"])


def _cover(rows):
    return pd.DataFrame(rows, columns=["household_id", "saq01", "saq02"])


def test_the_same_zone_code_in_two_regions_is_two_districts():
    df = _frame([("2011-12", "01010101601", "h1", "Tigray", "1"),
                 ("2011-12", "03010101601", "h2", "Amhara", "1")])
    hh = _cover([("h1", 1, 1), ("h2", 3, 1)])
    out = eth._namespace_district("2011-12", df, hh, hh["household_id"])
    assert out["District"].tolist() == ["0101", "0301"]
    eth._check_district_is_ea_prefix("2011-12", out)
    assert out.index.equals(df.index) and out["Region"].equals(df["Region"])


def test_a_household_off_the_cover_raises():
    df = _frame([("2011-12", "01010101601", "h1", "Tigray", "1")])
    hh = _cover([("h9", 1, 1)])
    with pytest.raises(ValueError, match="not on the household cover"):
        eth._namespace_district("2011-12", df, hh, hh["household_id"])


def test_a_household_with_two_keys_raises():
    df = _frame([("2011-12", "01010101601", "h1", "Tigray", "1")])
    hh = _cover([("h1", 1, 1), ("h1", 1, 2)])
    with pytest.raises(ValueError, match="two Region / Zone"):
        eth._namespace_district("2011-12", df, hh, hh["household_id"])


def test_a_key_that_is_not_the_ea_prefix_raises():
    df = _frame([("2011-12", "01020101601", "h1", "Tigray", "0101")])
    with pytest.raises(ValueError, match="not the prefix of their EA id"):
        eth._check_district_is_ea_prefix("2011-12", df)


def test_a_wave_without_covers_cannot_serve_a_bare_code():
    df = _frame([("1999-00", "01010101601", "h1", "Tigray", "1")])
    with pytest.raises(ValueError, match="cannot be keyed by its Region"):
        eth.cluster_features(df)


# ---------------------------------------------------------------------------
# requires_s3: the served table
# ---------------------------------------------------------------------------

@pytest.fixture(scope="module")
def served():
    import lsms_library as ll
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        return ll.Country("Ethiopia").cluster_features().reset_index()


@pytest.mark.requires_s3
def test_every_district_is_four_digits_and_the_ea_prefix(served):
    d = served["District"].astype("string")
    assert d.notna().all()
    assert d.str.fullmatch(r"\d{4}").all()
    assert (d == served["v"].astype("string").str[:4]).all()


@pytest.mark.requires_s3
@pytest.mark.parametrize("wave", WAVES)
def test_a_district_lies_in_one_region(served, wave):
    g = served[served["t"] == wave]
    assert (g.groupby("District")["Region"].nunique() == 1).all()
    # and its first two digits name that Region in this wave
    assert (g.groupby(g["District"].str[:2])["Region"].nunique() == 1).all()


#: Measured, cold build 2026-12-21 (base development 8034b77db): distinct
#: District per wave after namespacing -- the (Region, Zone) pairs on the
#: covers -- and the bare zone codes that occurred under more than one Region
#: before it (the collisions the key removes).
# 2021-22: 94 zones hold an EA; the market='District' tables carry 93, because
# zone 0415's one EA (9 sample households) has no household row in them.
DISTRICTS = {"2011-12": 69, "2013-14": 84, "2015-16": 84, "2018-19": 105, "2021-22": 94}
SHARED_BARE_CODES = {"2011-12": 17, "2013-14": 19, "2015-16": 19, "2018-19": 20, "2021-22": 20}


@pytest.mark.requires_s3
@pytest.mark.parametrize("wave", WAVES)
def test_the_measured_districts_and_the_collisions_they_remove(served, wave):
    g = served[served["t"] == wave]
    assert g["District"].nunique() == DISTRICTS[wave]
    bare = g["District"].str[2:].astype(int)
    assert int((g.groupby(bare)["Region"].nunique() > 1).sum()) == SHARED_BARE_CODES[wave]


def test_the_purchase_gap_qualification_is_kept():
    """Redundant for Ethiopia once District carries its Region (frame-equal,
    measured), and kept: it is framework, and Tanzania 2020-21 names Mbozi
    under two Regions (GH #2156; do not remove)."""
    from lsms_library import transformations
    assert transformations.PURCHASE_GAP_QUALIFIED_GEO == {"District": "Region"}
