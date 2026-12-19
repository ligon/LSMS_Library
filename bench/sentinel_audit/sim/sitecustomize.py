"""Install bench/sentinel_audit/decode_sim.py in every Python process.

Active only when ``SUE_DECODE_SET`` is set.  Put this directory first on
``PYTHONPATH``; ``make`` children inherit it, so script-path builds are
decoded too.  After ``lsms_library.local_tools`` has executed, its
``get_dataframe`` is wrapped -- before any other module binds the name.
"""
import os
import sys

if os.environ.get('SUE_DECODE_SET'):
    import importlib.abc
    import importlib.util

    class _PostImport(importlib.abc.MetaPathFinder):
        target = 'lsms_library.local_tools'

        def find_spec(self, name, path=None, target=None):
            if name != self.target:
                return None
            sys.meta_path.remove(self)
            try:
                spec = importlib.util.find_spec(name)
            finally:
                sys.meta_path.insert(0, self)
            if spec is None or spec.loader is None:
                return spec
            run = spec.loader.exec_module

            def exec_module(module):
                run(module)
                sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
                import decode_sim
                decode_sim.install(module)

            spec.loader.exec_module = exec_module
            return spec

    sys.meta_path.insert(0, _PostImport())
