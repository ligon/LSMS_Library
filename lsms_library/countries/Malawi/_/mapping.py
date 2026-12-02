"""Malawi country-level df_edit hooks (``Country.formatting_functions``).

Every callable bound in this module is collected by name: one named after a
declared table is that table's df_edit hook in every YAML wave, and one named
after a YAML variable becomes that variable's formatter.  So this namespace
binds the hooks and nothing else callable; helpers live in their own modules.

- ``shocks``: the GH #1834 occurrence/rank rule (``malawi_shocks.py``), the
  hook of every wave's shocks block (2024-25's own hook calls it too).
"""
import os as _os
import sys as _sys

_HERE = _os.path.dirname(_os.path.abspath(__file__))
if _HERE not in _sys.path:
    _sys.path.append(_HERE)

from malawi_shocks import experienced_shocks as shocks  # noqa: E402
