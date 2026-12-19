"""Malawi country-level df_edit hooks (``Country.formatting_functions``).

Every callable bound in this module is collected by name: one named after a
declared table is that table's df_edit hook in every YAML wave, and one named
after a YAML variable becomes that variable's formatter.  So this namespace
binds the hooks and nothing else callable; helpers live in their own modules.

- ``shocks``: the GH #1834 occurrence/rank rule (``malawi_shocks.py``), the
  hook of every wave's shocks block (2024-25's own hook calls it too).
"""
import pathlib as _pathlib

import lsms_library._formatting_leaf as _leaf


shocks = _leaf.load_callable(
    _pathlib.Path(__file__).with_name('malawi_shocks.py'), 'experienced_shocks')
