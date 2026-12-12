"""GH #1742: the Malawi ``cluster_features`` empty receipt names the live Makefile.

``country._MALAWI_CLUSTER_EMPTY_MAKE_DIGEST`` lets a warm read restore a typed
empty Malawi ``cluster_features`` emission (``_constructed_wave_empty``) only
while ``Malawi/_/Makefile`` is the reviewed one, the one with no Country
``cluster_features`` target (ledger ``1742-stock-cluster-empty`` §4).  The
receipt compares the operational digest at read time and goes False when the
Makefile changes, and a False receipt hands back the cached union instead, so
an empty-only selection is no longer the shape the cold build gives.  Nothing
else noticed: R22 and R25 (GH #1275) edited the Makefile and the constant
stayed stale.  These tests fail on any Makefile edit until the constant is
renewed, after the recheck the last test automates.
"""
import shutil
import sys
from pathlib import Path

import pytest

from lsms_library import country
from lsms_library.paths import countries_root

MAKEFILE = countries_root() / 'Malawi' / '_' / 'Makefile'


def test_receipt_digest_names_the_live_makefile():
    live = country._wave_leaf_make_digest(MAKEFILE)
    assert live is not None, 'the Makefile is not a readable regular file'
    assert live == country._MALAWI_CLUSTER_EMPTY_MAKE_DIGEST, (
        'Malawi/_/Makefile changed: recheck that it has no Country cluster_features '
        'rule or script, then renew _MALAWI_CLUSTER_EMPTY_MAKE_DIGEST to ' + live)


def test_an_edited_makefile_does_not_match(tmp_path):
    """The comparison is not vacuous: one executable line changes the digest,
    and a comment line does not."""
    edited = tmp_path / 'Makefile'
    text = MAKEFILE.read_bytes()
    assert text.endswith(b'\n')
    edited.write_bytes(text + b'# a comment\n')
    assert country._wave_leaf_make_digest(edited) == country._MALAWI_CLUSTER_EMPTY_MAKE_DIGEST
    edited.write_bytes(text + b'livestock_waves += 2099-00\n')
    assert country._wave_leaf_make_digest(edited) != country._MALAWI_CLUSTER_EMPTY_MAKE_DIGEST


_MAKE_ENV = ('MAKEFILES', 'MAKEFLAGS', 'GNUMAKEFLAGS', 'MFLAGS', 'MAKEOVERRIDES')


@pytest.mark.skipif(sys.platform != 'linux' or not shutil.which('make'),
                    reason='the receipt is admitted only on Linux with GNU make')
def test_the_reviewed_makefile_still_has_no_country_cluster_builder(monkeypatch):
    """The recheck the renewal depends on, asked of make (``make -n`` under an
    empty root), not of a regex: the Makefile has ``%.parquet: %.py`` catch-alls.

    The receipt refuses inherited make directives, and ``make test`` sets
    ``MAKEFLAGS``, so they are cleared here: this asks about the Makefile."""
    for name in _MAKE_ENV:
        monkeypatch.delenv(name, raising=False)
    c = country.Country('Malawi', preload_panel_ids=False)
    assert not (c.file_path / '_' / 'cluster_features.py').exists()
    assert c._has_country_builder('cluster_features') is False
    make = shutil.which('make', path=country._script_subprocess_env().get('PATH'))
    if make and Path(make).resolve() == Path('/usr/bin/make').resolve():
        assert c._reviewed_cluster_empty_without_builder('cluster_features') is True
