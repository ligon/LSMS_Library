"""Malawi country-level df_edit hooks (``Country.formatting_functions``).

Every callable bound in this module is collected by name: one named after a
declared table is that table's df_edit hook in every YAML wave, and one named
after a YAML variable becomes that variable's formatter.  So this namespace
binds the hooks and nothing else callable; helpers live in their own modules.

- ``shocks``: the GH #1834 occurrence/rank rule (``malawi_shocks.py``), the
  hook of every wave's shocks block (2024-25's own hook calls it too).
- ``household_rainfall``: the producer's rainfall for the panel households
  (GH #2292, ``malawi_household_rainfall.py``), the hook of the 2016-17 and
  2019-20 blocks.
- ``household_residence``: how far a panel household lives from its 2010 location
  (GH #2291, ``malawi_household_residence.py``), the hook of the 2013-14,
  2016-17 and 2019-20 blocks.
"""
import pathlib as _pathlib

import lsms_library._formatting_leaf as _leaf


private_transfers = _leaf.load_callable(
    _pathlib.Path(__file__).with_name('malawi_transfers.py'), 'private_transfers')

shocks = _leaf.load_callable(
    _pathlib.Path(__file__).with_name('malawi_shocks.py'), 'experienced_shocks')

employment_screens = _leaf.load_callable(
    _pathlib.Path(__file__).with_name('malawi_employment_screens.py'), 'employment_screens')

labor = _leaf.load_callable(
    _pathlib.Path(__file__).with_name('malawi_employee_pay.py'), 'labor')

household_rainfall = _leaf.load_callable(
    _pathlib.Path(__file__).with_name('malawi_household_rainfall.py'), 'household_rainfall')

household_residence = _leaf.load_callable(
    _pathlib.Path(__file__).with_name('malawi_household_residence.py'), 'household_residence')
