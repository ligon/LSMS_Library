"""GH #2426: Cote d'Ivoire 2018-19 plot_inputs gram fillers (3,650 g, 3,600 g) and 350 kg.

Verifies the served ``plot_inputs`` behavior for ``2018-19/Data/Menage/s16b_me_CIV2018.dta``:

* ``s16bq03a == 350`` (4,444 applied lines: 4,442 in Kilogramme, 2 in Litre; GH #1235),
  ``s16bq03a == 3,650`` (109 of 119 Gramme lines; GH #2426), and
  ``s16bq09a == 3,600`` (73 of 83 Gramme purchase lines; GH #2426) decode to missing in
  ``plot_inputs``.
* Valid amounts (>= 4,080 g in grams, plus Kg bought, Litre, Tonne, and Charrette) and
  purchase flags/payments (``Value_purchased``, 100 to 1,020,000 CFA on the 73 decoded gram
  purchases) remain intact.
* ``missing_codes.native()`` recovers the exact released values (350, 3,650, 3,600, and the
  unruled 370 g gift floor on 16 of 22 Gramme gift lines).

Fast unit tests need no microdata; data-backed tests are marked ``requires_s3`` and skip
cleanly if the 2018-19 source file is unavailable offline.
"""
from __future__ import annotations

import warnings

import numpy as np
import pandas as pd
import pytest

import lsms_library as ll
from lsms_library import missing_codes as mc
from lsms_library.local_tools import get_dataframe
from lsms_library.paths import countries_root

FILE = "2018-19/Data/Menage/s16b_me_CIV2018.dta"


@pytest.fixture(autouse=True)
def _fresh_specs():
    mc._load_country.cache_clear()
    yield
    mc._load_country.cache_clear()


class TestUnitGramFillers:
    """Data-free tests of the GH #1235 / #2426 missing-code rules on s16b."""

    def test_missing_codes_declares_350_3650_3600_and_leaves_370_unruled(self):
        path = countries_root() / "CotedIvoire" / "_" / mc.CURATED_FILE
        s16b_decisions = [d for d in mc.load_decisions(path) if d.file == FILE]
        pairs = sorted((d.variable, d.codes, d.meanings, d.tier) for d in s16b_decisions)
        assert pairs == [
            ("s16bq03a", (350,), ("missing",), "B"),
            ("s16bq03a", (3650,), ("missing",), "B"),
            ("s16bq09a", (3600,), ("missing",), "B"),
        ]
        assert not any(d.variable == "s16bq07a" for d in s16b_decisions)

    def test_decode_blanks_fillers_and_preserves_valid_amounts_and_payments(self):
        frame = pd.DataFrame({
            "s16bq03a": [350.0, 3650.0, 4080.0, 500.0, 2.0],
            "s16bq09a": [50.0, 3600.0, 4080.0, 500.0, 2.0],
            "s16bq09c": [15000.0, 6500.0, 48000.0, 150000.0, 5000.0],
            "s16bq07a": [np.nan, 370.0, np.nan, 50.0, np.nan],
        })
        out, mask, reports = mc.decode(frame, "CotedIvoire", FILE)
        assert out["s16bq03a"].isna().tolist() == [True, True, False, False, False]
        assert out["s16bq09a"].isna().tolist() == [False, True, False, False, False]
        # Valid amounts (>= 4,080 g, 500 kg, 2 L), payments, and gift 370 stay intact.
        assert out.loc[2, "s16bq03a"] == 4080.0
        assert out.loc[2, "s16bq09a"] == 4080.0
        pd.testing.assert_series_equal(out["s16bq09c"], frame["s16bq09c"])
        pd.testing.assert_series_equal(out["s16bq07a"], frame["s16bq07a"])
        assert mask is not None
        assert sorted((r["variable"], r["code"], r["cells"]) for r in reports) == [
            ("s16bq03a", 350, 1),
            ("s16bq03a", 3650, 1),
            ("s16bq09a", 3600, 1),
        ]


def _s16b_available_locally() -> bool:
    import yaml
    from lsms_library.paths import data_root
    dvc = countries_root() / "CotedIvoire" / (FILE + ".dvc")
    if not dvc.exists():
        return (countries_root() / "CotedIvoire" / FILE).exists()
    meta = yaml.safe_load(dvc.read_text(encoding="utf-8")) or {}
    outs = meta.get("outs") or []
    if not outs or not outs[0].get("md5"):
        return False
    md5 = outs[0]["md5"]
    return (data_root() / "dvc-cache" / md5[:2] / md5[2:]).exists()


def _require_s16b():
    import os
    from lsms_library.config import s3_creds_path
    has_creds = bool(
        (os.environ.get("AWS_ACCESS_KEY_ID") and os.environ.get("AWS_SECRET_ACCESS_KEY"))
        or (s3_creds_path().exists() and "aws_access_key_id" in s3_creds_path().read_text())
    )
    if not _s16b_available_locally() and not has_creds:
        pytest.skip("CotedIvoire 2018-19 s16b blob absent in offline local L1 cache")
    fn = countries_root() / "CotedIvoire" / FILE
    with mc.native():
        native = get_dataframe(fn, convert_categoricals=False)
    return fn, native


class TestReleasedCiv2018PlotInputs:
    """Data-backed verification on the released 2018-19 s16b file and built plot_inputs."""

    @pytest.fixture(scope="class")
    def released(self):
        fn, native = _require_s16b()
        with warnings.catch_warnings():
            warnings.simplefilter("ignore")
            served = ll.Country("CotedIvoire")["2018-19"].plot_inputs()
        return fn, native, served

    def test_gram_fillers_decode_to_missing_while_valid_amounts_stay_intact(self, released):
        _, _, pi = released
        assert len(pi) == 11259

        # Used, grams: 109 of 119 lines (3,650 g) decode to NA; 10 valid lines >= 4,080 g stay.
        u = pi.index.get_level_values("u").astype(str)
        gram_used = pi[u == "Gramme"]
        assert len(gram_used) == 119
        assert int(gram_used["Quantity"].isna().sum()) == 109
        valid_used = gram_used["Quantity"].dropna()
        assert len(valid_used) == 10
        assert float(valid_used.min()) == 4080.0

        # Bought, grams: 73 of 83 lines (3,600 g) decode to NA; 10 valid lines >= 4,080 g stay.
        gram_bought = pi[pi["Unit_purchased"].astype(str) == "Gramme"]
        assert len(gram_bought) == 83
        decoded_bought = gram_bought[gram_bought["Quantity_purchased"].isna()]
        valid_bought = gram_bought["Quantity_purchased"].dropna()
        assert len(decoded_bought) == 73
        assert len(valid_bought) == 10
        assert float(valid_bought.min()) == 4080.0

        # Purchases and payments stay intact on all 73 decoded gram purchase lines.
        assert bool(decoded_bought["Purchased"].all())
        payments = decoded_bought["Value_purchased"]
        assert payments.notna().all()
        assert float(payments.min()) == 100.0
        assert float(payments.max()) == 1020000.0
        assert int(payments.nunique()) == 45
        assert float(payments.median()) == 6500.0

    def test_non_gram_purchases_and_unruled_gift_370_stay_intact(self, released):
        _, _, pi = released
        # Kg bought, Litre, Tonne, and Charrette have no decoded Quantity_purchased NA.
        for unit in ("Kg", "Litre", "Tonne", "Charrette"):
            sub = pi[pi["Unit_purchased"].astype(str) == unit]
            assert len(sub) > 0
            assert int(sub["Quantity_purchased"].isna().sum()) == 0
        # Kg bought reaches down to 0.25 kg (no 350 kg floor on purchases).
        kg_bought = pi[pi["Unit_purchased"].astype(str) == "Kg"]["Quantity_purchased"]
        assert float(kg_bought.min()) == 0.25

        # Gift quantity 370 g (16 of 22 Gramme gift lines) is unruled and served as filed.
        gram_gift = pi[pi["Unit_received_as_gift"].astype(str) == "Gramme"]
        assert len(gram_gift) == 22
        assert int(gram_gift["Quantity_received_as_gift"].eq(370).sum()) == 16
        assert int(gram_gift["Quantity_received_as_gift"].isna().sum()) == 0

    def test_native_context_recovers_released_values_and_post_collection_signature(self, released):
        fn, native, _ = released
        applied = native["s16bq02"].eq(1)
        assert int((native["s16bq03a"].eq(350) & applied).sum()) == 4444
        assert int((native["s16bq03a"].eq(350) & native["s16bq03b"].eq(2) & applied).sum()) == 4442
        assert int((native["s16bq03a"].eq(3650) & applied).sum()) == 109
        assert int((native["s16bq09a"].eq(3600) & applied).sum()) == 73
        assert int((native["s16bq07a"].eq(370) & applied).sum()) == 16

        # Both gram fillers occur exclusively on Gramme (code 1) lines.
        assert native.loc[native["s16bq03a"].eq(3650), "s16bq03b"].eq(1).all()
        assert native.loc[native["s16bq09a"].eq(3600), "s16bq09b"].eq(1).all()
        assert native.loc[native["s16bq07a"].eq(370), "s16bq07b"].eq(1).all()

        # 14 of 16 gift-370 lines sit beside 3,650 g used; 2 sit beside 350 kg used.
        g370 = native[native["s16bq07a"].eq(370) & applied]
        assert int((g370["s16bq03a"].eq(3650) & g370["s16bq03b"].eq(1)).sum()) == 14
        assert int((g370["s16bq03a"].eq(350) & g370["s16bq03b"].eq(2)).sum()) == 2

        # Post-collection signature: grappe 117 menage 5 (Phosphates) has 3,600 + 370 > 3,650,
        # violating the CAPI E2 check (s16Bq09a + s16Bq07a <= s16Bq03a on matching units).
        e2_viol = native[
            native["s16bq05"].eq(1)
            & native["s16bq08"].eq(1)
            & native["s16bq03b"].eq(native["s16bq07b"])
            & native["s16bq03b"].eq(native["s16bq09b"])
            & ((native["s16bq09a"] + native["s16bq07a"]) > native["s16bq03a"])
        ]
        assert len(e2_viol) == 1
        row = e2_viol.iloc[0]
        assert (int(row["grappe"]), int(row["menage"]), int(row["s16bq01"])) == (117, 5, 4)
        assert (row["s16bq03a"], row["s16bq07a"], row["s16bq09a"]) == (3650.0, 370.0, 3600.0)

        # Normal read decodes 350, 3,650, and 3,600 while preserving 370.
        decoded = get_dataframe(fn, convert_categoricals=False)
        assert int(decoded["s16bq03a"].isin([350, 3650]).sum()) == 0
        assert int(decoded["s16bq09a"].eq(3600).sum()) == 0
        assert int(decoded["s16bq07a"].eq(370).sum()) == 16
