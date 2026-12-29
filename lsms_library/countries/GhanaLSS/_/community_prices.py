"""Concatenate wave-level community_prices parquets for GhanaLSS (GH #562, 3a).

Each wave's ``GhanaLSS/<wave>/_/community_prices.py`` builds that wave's OWN
market/community price survey into the canonical shape documented in
``_/glss_prices.py``: index (t, v, j, u, obs), reported columns Price,
NumberOfUnits, Description.  The only country transformation is concatenation.

Six of the seven waves ship a price file (PRICE.DAT for GLSS1/2, G3PRICE /
G4PRICE for GLSS3/4, PRICES/price_sec* for GLSS6, g7price for GLSS7).
2005-06 (GLSS5) fielded the same price questionnaire (G5QPrice.pdf) but no
price dataset is distributed -- adjudicated ``asked-not-distributed`` in
.coder/coverage/absent_verdicts.csv; absent here (reported, not imputed).

v is the price survey's own cluster id on the SAME keyspace as sample().v
and is NATIVE in the index: there is no household i, so the framework's
_join_v_from_sample does not apply.  No cross-wave id_walk is needed --
clusters are wave-specific (1xxx ... 7xxxx, CONTENTS.org).

Run directly to concatenate existing outputs. The Make target and the
framework's Python fallback can also build the waves. The explicit Make
backend has already prepared its inputs privately (GH #1288).
"""
import json
import os
import sys
import warnings

import pandas as pd

from lsms_library import Country
from lsms_library.country import _declared_index_levels
from lsms_library.local_tools import (
    _CountryCacheFooter, _WAVE_STAMP_ENV, _WAVE_STAMP_KEY, get_dataframe, to_parquet,
)
from lsms_library.paths import data_root


TABLE = 'community_prices'


def _read_contribution(wave, path, visits, yaml_path, *, allow_unstamped):
    """Read the whole physical output, including any other visits in its folder."""
    context = f"GhanaLSS community_prices: wave {', '.join(visits)}"
    if not path.is_file():
        raise FileNotFoundError(
            f"{context} declares community_prices but its parquet was not built "
            f"at {path}. Check the wave producer (GH #1287).")
    # to_parquet publishes by atomic replacement. Do not grade one
    # producer's footer against a frame read from a different file.
    with path.open('rb') as stream:
        frame = get_dataframe(path)
        if not os.path.samestat(os.fstat(stream.fileno()), path.stat()):
            raise RuntimeError(f'{context} parquet changed during compilation')
        footer = _CountryCacheFooter(stream)
    if yaml_path:
        current = footer._country_hash_grade(wave._input_hash(TABLE)) == 'fresh'
    else:
        current = wave.country._wave_file_is_current(path, TABLE, footer=footer)
    if not current:
        if (not allow_unstamped or not footer.parsed or _WAVE_STAMP_KEY in footer.metadata
                or footer._country_hash_grade(wave._input_hash(TABLE)) != 'legacy'):
            raise RuntimeError(f'{context} has a stale or unproved parquet at {path}')
        # A manually run wave script has no parent to supply a launch stamp.
        warnings.warn(f'{context} has no freshness proof. Run the country Make '
                      'target to build verified inputs.', RuntimeWarning)
    expected = _declared_index_levels(wave.country._materialization_entry(TABLE))
    if expected and list(frame.index.names) != expected:
        raise ValueError(f'{context} has an unexpected index in {path}')
    if 't' not in frame.index.names or not frame.index.get_level_values('t').isin(visits).all():
        raise ValueError(f'{context} has missing or unexpected wave labels in {path}')
    missing = set(wave._required_scheme_columns(TABLE)) - set(frame.columns)
    if missing:
        raise ValueError(f'{context} lacks required columns {sorted(missing)}')
    return frame


# A framework launch supplies a stamp even when Make is unavailable.
country = Country('GhanaLSS', preload_panel_ids=False)
build = sys.argv[1:] == ['--build-waves'] or bool(os.environ.get(_WAVE_STAMP_ENV))
prepared = [country.name, TABLE] in json.loads(os.environ.get('LSMS_MAKE_BUILD_STACK', '[]'))

# Use the same inventory as Make preparation: one contribution per physical output,
# including YAML declarations. A leftover file never declares a wave.
pieces = []
for rel, (visits, yaml_path) in country._make_wave_inputs(TABLE).items():
    wave = country[visits[0]]
    context = f"GhanaLSS community_prices: wave {', '.join(visits)}"
    try:
        if build and not prepared:
            # Use Wave's launch/staleness checks, including the Python fallback
            # when Make is unavailable. Read the unsliced physical output below.
            if yaml_path:
                country._materialize_make_yaml(TABLE, visits)
            else:
                wave.community_prices()
        pieces.append(_read_contribution(wave, data_root() / rel, visits, yaml_path,
                                         allow_unstamped=not (build or prepared)))
    except Exception as error:
        error.add_note(f'{context}: refusing incomplete country output (GH #1287).')
        raise

if not pieces:
    raise ValueError('GhanaLSS community_prices: no wave declares this table')

p = pd.concat(pieces)
if not p.index.is_unique:
    raise ValueError('GhanaLSS community_prices: (t,v,j,u,obs) not unique after concat')

to_parquet(p, '../var/community_prices.parquet')
