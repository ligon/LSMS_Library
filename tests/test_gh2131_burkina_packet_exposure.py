"""Check which consumption lines use the national packet weight (GH #2131)."""

import numpy as np
import pytest

from lsms_library import Country, ehcvm


@pytest.mark.requires_s3
def test_medium_pasta_packet_weight_by_sample():
    """Keep the purchase question separate from the packet that was consumed."""
    food = Country("Burkina_Faso").food_acquired(waves=["2018-19", "2021-22"])
    packets = food.xs(("Pâtes alimentaires", "Paquet (Moyen)"), level=["j", "u"])
    wave = packets.index.get_level_values("t")
    cross_section = packets.index.get_level_values("i").astype(str).str.startswith("CS_")
    later = wave == "2021-22"
    groups = [
        (wave == "2018-19", 492, 478),
        (later & ~cross_section, 247, 228),
        (later & cross_section, 654, 616),
    ]
    for selected, rows, purchases in groups:
        sample = packets.loc[selected]
        assert len(sample) == rows
        assert (sample.index.get_level_values("s") == "purchased").sum() == purchases

    # Table product 20 has 26 weighings for unit 129, size 2. The median
    # measures the consumption unit, even when the last purchase differs.
    key = ehcvm.nsu_derivation_key("Burkina_Faso")
    assert packets["Derivation"].fillna("").str.split("+", regex=False).map(
        lambda keys: key in keys
    ).all()
    assert packets[["Quantity_kg", "Quantity"]].notna().all().all()
    np.testing.assert_allclose(
        packets["Quantity_kg"].to_numpy(dtype=float),
        0.22525 * packets["Quantity"].to_numpy(dtype=float),
    )
