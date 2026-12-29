"""Check the source basis, evidence and reversible ESS 10B unit change."""

import pandas as pd
import pytest

import lsms_library as ll
from lsms_library.countries.Ethiopia._ import ethiopia as eth
from lsms_library.local_tools import get_dataframe
from lsms_library.paths import countries_root
from lsms_library.transformations import KNOWN_METRIC


KEY = "Ethiopia::community_prices::inferred-grams"
FIELDS = ["ea_id", "cs10bq00", "cs10bq02", "cs10bq03", "cs10bq04", "cs10bq05"]
GRAIN = ["t", "v", "j", "u"]


def _quotes():
    rows = [
        ("A", 1, 4, 1, 1000, 10),
        ("B", 1, 4, 2, 900, 9),
        ("C", 1, 4, 2, 1100, 11),
        ("D", 1, 4, 1, 1, 10),
    ]
    # Genuine bulk lots. Nine further areas bring us to ten other kg votes.
    rows += [(str(i), 1, 4, 1, 1000, 12000) for i in range(9)]
    return pd.DataFrame(rows, columns=FIELDS)


def test_evidence_is_by_item_and_other_area():
    x = _quotes()
    assert eth._ess10b_supported(x) == [0]
    # Repeating one area does not give the tenth vote.
    x.loc[12, "ea_id"] = "7"
    assert eth._ess10b_supported(x) == []


@pytest.mark.parametrize("row, column, answer", [
    (0, "cs10bq00", 2), (0, "cs10bq04", 999), (0, "cs10bq03", 2),
    (1, "cs10bq00", 2), (1, "cs10bq02", 5), (1, "ea_id", "A"),
    (1, "ea_id", "C"), (1, "cs10bq04", 899), (2, "cs10bq05", 12),
    (3, "cs10bq05", 11), (3, "cs10bq02", 5), (3, "ea_id", "A"),
])
def test_missing_corroboration_leaves_kg_alone(row, column, answer):
    x = _quotes()
    x.loc[row, column] = answer
    assert eth._ess10b_supported(x) == []


def test_plausible_transposition_is_withheld():
    x = _quotes()
    # Both 30 birr for 1 kg and 1000 birr for 30 kg fit.
    x.loc[:3, "cs10bq05"] = 30
    x.loc[4:, "cs10bq05"] = 30000
    assert eth._ess10b_supported(x) == []


def test_repeated_offers_have_one_vote_per_market():
    x = _quotes()
    x = pd.concat([x, x.iloc[[4] * 30]], ignore_index=True)
    x.loc[13:, "cs10bq05"] = 100000
    assert eth._ess10b_supported(x) == [0]


@pytest.mark.requires_s3
def test_price_quotes_round_trip_to_the_original_answers():
    country = ll.Country("Ethiopia")
    frame = country.community_prices(currency=None)
    assert list(frame.index.names) == GRAIN
    assert frame.index.is_unique and len(frame) == 45257
    assert frame.attrs["derivations"]["Ethiopia"][KEY]["rows"] == 84
    assert frame.Derivation.notna().sum() == 84
    assert KNOWN_METRIC["gram"] == .001
    inputs = country.derivation_inputs(KEY)
    assert inputs.index.is_unique and len(inputs) == 84
    assert inputs.u.eq("Kg").all() and inputs.cs10bq03.eq(1).all()
    assert inputs.cs10bq00.eq(1).all() and inputs.cs10bq04.eq(1000).all()

    for t, suffix, n in [("2018-19", "4", 75), ("2021-22", "5", 9)]:
        wave = frame.xs(t, level="t", drop_level=False).reset_index()
        mask = wave.Derivation.eq(KEY).fillna(False)
        assert mask.sum() == n and wave.loc[mask, "u"].eq("Gram").all()
        marked = wave.loc[mask].set_index(GRAIN[:-1], verify_integrity=True)
        source = inputs.xs(t, level="t", drop_level=False).reindex(marked.index)
        assert source.cs10bq05.notna().all()
        assert source.cs10bq05.eq(marked.Price).all()
        assert source.cs10bq04.eq(marked.Quantity).all()
        assert (marked.Quantity * KNOWN_METRIC["gram"]).eq(1).all()

        # Reverse just the tagged rows, leaving genuine g and kg quotes alone.
        wave.loc[mask, "u"] = source.u.to_numpy()
        restored = wave.set_index(GRAIN, verify_integrity=True)[["Price", "Quantity"]]
        path = countries_root() / "Ethiopia" / t / "Data" / f"sect10b_com_w{suffix}.dta"
        original = eth.community_prices_for_wave(
            t, get_dataframe(path, convert_categoricals=True),
            dict(v="ea_id", item="cs10bq02", unit="cs10bq03", price="cs10bq05",
                 quantity="cs10bq04", avail="cs10bq00", avail_yes="Yes"),
        ).droplevel("i")
        pd.testing.assert_frame_equal(restored.sort_index(), original.sort_index(),
                                      check_dtype=False, check_index_type=False, check_exact=True)


@pytest.mark.requires_s3
def test_community_units_survive_feature_and_currency_conversion():
    country = ll.Country("Ethiopia")
    local = country.community_prices(currency=None)
    columns = ["Price", "Quantity", "Derivation"]
    pooled = ll.Feature("community_prices")(["Ethiopia"])
    assert set(pooled.index.get_level_values("country")) == {"Ethiopia"}
    recovered = pooled.reset_index().set_index(GRAIN, verify_integrity=True)[columns]
    pd.testing.assert_frame_equal(recovered.sort_index(), local[columns].sort_index(),
                                  check_dtype=False, check_index_type=False, check_exact=True)
    for unit in ("FX", "PPP-2017"):
        converted = country.community_prices(numeraire=unit).droplevel("currency")
        assert local.index.equals(converted.index)
        assert local.Derivation.equals(converted.Derivation)
        assert local.Quantity.equals(converted.Quantity)
        assert converted.Price.notna().all() and converted.Price.ne(local.Price).all()


@pytest.mark.requires_s3
def test_review_is_bound_to_the_approved_answers(monkeypatch):
    # Even an intact comparison and count cannot approve a different item key.
    t = "2021-22"
    path = countries_root() / "Ethiopia" / t / "Data" / "sect10b_com_w5.dta"
    mapped = eth._community_price_rows

    def renamed(*args):
        out = mapped(*args)
        out["j"] = out["j"] + " (different)"
        return out

    monkeypatch.setattr(eth, "_community_price_rows", renamed)
    with pytest.raises(ValueError, match="reviewed price answers changed"):
        eth.derive_ess10b_inferred_grams(t, path)
