"""Ethiopia country-level df_edit hooks (``Country.formatting_functions``).

Every callable bound in this module is collected by name: one named after a
declared table is that table's df_edit hook in every YAML wave, and one named
after a YAML variable becomes that variable's formatter.  So this namespace
binds the hooks and nothing else callable; helpers live in their own modules.

- ``labor``: the annual wage jobs (GH #2275, ``ethiopia_employee_pay.py``).
- ``employment_screens`` retains section 4 answers at person grain (#2275).
- ``private_transfers`` handles gifts from individuals (#2276).
- ``nonfood_expenditures``: the last-month and last-12-months item lists
  (GH #2327, ``ethiopia_nonfood.py``), the hook of every wave's
  nonfood_expenditures block.
- ``shocks``: the GH #1917 occurrence/rank rule (``ethiopia_shocks.py``), the
  hook of every wave's shocks block.
- ``crop_disposition``: the section 11 uses (GH #2125,
  ``ethiopia_crop_disposition.py``), the hook of every wave's crop_disposition
  block.
- ``food_away``: meals and drinks away from home (GH #2323,
  ``ethiopia_food_away.py``), the hook of the W2-W5 food_away blocks.
- ``household_rainfall``: the producer's household rainfall (GH #2294,
  ``ethiopia_household_rainfall.py``), the hook of the W1 and W3-W5 blocks.
"""
import pathlib as _pathlib

import lsms_library._formatting_leaf as _leaf

nonfood_expenditures = _leaf.load_callable(
    _pathlib.Path(__file__).with_name('ethiopia_nonfood.py'), 'nonfood_expenditures')

shocks = _leaf.load_callable(
    _pathlib.Path(__file__).with_name('ethiopia_shocks.py'), 'experienced_shocks')

crop_disposition = _leaf.load_callable(
    _pathlib.Path(__file__).with_name('ethiopia_crop_disposition.py'), 'crop_disposition')

food_away = _leaf.load_callable(
    _pathlib.Path(__file__).with_name('ethiopia_food_away.py'), 'food_away')

household_rainfall = _leaf.load_callable(
    _pathlib.Path(__file__).with_name('ethiopia_household_rainfall.py'), 'household_rainfall')

labor = _leaf.load_callable(
    _pathlib.Path(__file__).with_name('ethiopia_employee_pay.py'), 'labor')

employment_screens = _leaf.load_callable(
    _pathlib.Path(__file__).with_name('ethiopia_employment_screens.py'), 'employment_screens')

private_transfers = _leaf.load_callable(
    _pathlib.Path(__file__).with_name('ethiopia_transfers.py'), 'private_transfers')
