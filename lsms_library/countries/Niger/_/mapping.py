"""Niger country-level df_edit hooks (``Country.formatting_functions``).

Every callable bound in this module is collected by name: one named after a
declared table is that table's df_edit hook in every YAML wave that has no
hook of its own, and one named after a YAML variable becomes that variable's
formatter.  So this namespace binds the hooks and nothing else callable;
helpers live in their own modules (the Malawi pattern, GH #1834).

- ``employment_screens`` retains the EHCVM activity and job questions (GH #2275).
- ``labor``: the EHCVM annual jobs and salary periods (GH #2275).
- ``shocks``: the GH #1917 occurrence rule (``niger_shocks.py``), the hook of
  2011-12 and 2014-15 (ECVMA).  The EHCVM waves (2018-19, 2021-22) have their own
  ``shocks`` hook, which calls the same rule after its coping step.
"""
import pathlib as _pathlib

from lsms_library._ehcvm_employment_screens import niger_employment_screens as employment_screens
from lsms_library.ehcvm_employee_pay import labor as labor
import lsms_library._formatting_leaf as _leaf


shocks = _leaf.load_callable(
    _pathlib.Path(__file__).with_name('niger_shocks.py'), 'experienced_shocks')
