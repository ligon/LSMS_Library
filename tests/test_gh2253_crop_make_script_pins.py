"""Reviewed strict-Make crop script digests match on-disk scripts (issue 2253)."""
from __future__ import annotations

import pytest

from lsms_library import country
from lsms_library.local_tools import cached_file_hash
from lsms_library.paths import countries_root


@pytest.mark.parametrize("name, pins", [
    ("Mali", country._MALI_CROP_MAKE_SCRIPT_DIGESTS),
    ("Ethiopia", country._ETHIOPIA_CROP_MAKE_SCRIPT_DIGESTS),
])
def test_every_crop_script_pin_matches_its_script(name, pins):
    actual = {
        w: cached_file_hash(countries_root() / name / w / "_" / "crop_production.py")
        for w in pins
    }
    assert actual == pins


@pytest.mark.parametrize("name, digest", [
    ("Mali", country._MALI_CROP_MAKE_DIGEST),
    ("Ethiopia", country._ETHIOPIA_CROP_MAKE_DIGEST),
    ("Niger", country._NIGER_CROP_MAKE_DIGEST),
])
def test_every_crop_make_leaf_pin_matches_its_makefile(name, digest):
    assert country._wave_leaf_make_digest(countries_root() / name / "_" / "Makefile") == digest
