"""Opt-in logical table declarations for shared physical wave folders.

Keep the ordinary Wave declarations unchanged: their code participates in
every existing table's build fingerprint.
"""
import hashlib
import json

from .country import Wave
from .local_tools import cached_file_hash


class LogicalTableWave(Wave):
    @property
    def data_scheme(self):
        scope = self.country.resources["Logical Table Waves"]
        return [table for table in super().data_scheme
                if table not in scope or self.year in scope[table]]

    def _input_hash(self, table):
        fingerprint = super()._input_hash(table)
        scope = self.country.resources["Logical Table Waves"]
        if fingerprint is None or table not in scope:
            return fingerprint
        return hashlib.sha256(json.dumps([
            fingerprint, scope[table], cached_file_hash(__file__),
        ]).encode()).hexdigest()
