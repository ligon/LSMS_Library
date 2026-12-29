"""Build plot_inputs for Niger ECVMA 2014-15 (GAP 2, item-level).

Single source file: ECVMA2_AS02CP1.dta — the household agricultural-input
roster, one row per (crop, input-type) the household was asked about.  The
layout of 2011-12 in UPPERCASE columns, except question 8, whose 08B is the
amount in 2011-12 and the unit here:
  AS02CQ02  input type (organic / inorganic fert / phyto / 7 seed slots)
  AS02CQ03  USED this input? (1=Oui / 2=Non) — the application gate
  AS02CQ04  crop (same crop codes as the harvest module)
  AS02CQ05A / AS02CQ05B   quantity used + native unit
  AS02CQ07  purchased? (1=Oui / 2=Non)
  AS02CQ08A quantity purchased, in the purchase's own unit
  AS02CQ08B = Unit_purchased, in the vocabulary of `u` as in the EHCVM waves
            (ehcvm.served_unit_labels), on purchases only: on 270-8-0 slot 12
            every purchase answer is the missing code (9, 999, 9, 99,999,999),
            and 9 would read as Sac.  On 143 of 2,872 purchases it is not the
            unit of use `u`
  AS02CQ08C amount paid, FCFA ("valeur totale des intrants achetés, y compris
            les paiements en nature") = Value_purchased (GH #2395), as
            recorded: blank missing, zero zero, never a reason to serve a row.
            The code 99,999,999 is decoded at the read (_/missing_codes.yml).

Only the rows the household actually applied are reported inputs, so we
keep AS02CQ03==1.  i is built from (GRAPPE, MENAGE, EXTENSION) via niger.i
-- the full ECVMA2 household key, matching this wave's sample / roster /
crop_production idxvars (GH #679).  No plot column; grain is
(t, i, input, crop, u, input_obs).
"""
from pathlib import Path

import pandas as pd

from lsms_library.ehcvm import served_unit_labels
from lsms_library.local_tools import get_dataframe, get_formatting_functions, to_parquet

# Bind the country helper named by this Wave's cache key (ledger GH #1742).
_country = get_formatting_functions(
    Path(__file__).absolute().parents[2] / '_' / 'niger.py', 'niger')
niger_i = _country['i']
_input_maps = _country['_input_maps']
_input_labels = _country['_input_labels']
_unit_labels = _country['_unit_labels']
_finish_plot_inputs = _country['_finish_plot_inputs']
_ecvma_input_observations = _country['_ecvma_input_observations']
_crop_maps = _country['_crop_maps']
_crop_labels = _country['_crop_labels']


def _served_units(series):
    """The purchase unit as the API serves `u` (Kilogramme -> Kg); NA stays NA.
    Same helper as the EHCVM waves."""
    raw = series.astype('string').str.strip()
    known = raw.dropna().unique()
    served = dict(zip(known, served_unit_labels('Niger', known)))
    return raw.map(served).astype('string')


base = '../Data/NER_2014_ECVMA-II_v02_M_STATA8/'
src = get_dataframe('../Data/NER_2014_ECVMA-II_v02_M_STATA8/ECVMA2_AS02CP1.dta', convert_categoricals=True)
srcn = get_dataframe('../Data/NER_2014_ECVMA-II_v02_M_STATA8/ECVMA2_AS02CP1.dta', convert_categoricals=False)

input_map, unit_map, _ = _input_maps()
crop_map, _ = _crop_maps()

# Keep only inputs the household actually applied (AS02CQ03 == 1 = Oui).
applied = srcn['AS02CQ03'] == 1
src = src[applied.values]
srcn = srcn[applied.values]

hh = src.apply(lambda r: niger_i(pd.Series([r['GRAPPE'], r['MENAGE'], r['EXTENSION']],
                                           index=['GRAPPE', 'MENAGE', 'EXTENSION'])), axis=1)

# purchased: AS02CQ07 1 = Oui -> True, 2 = Non -> False (9 Manquant -> NA)
purchased = srcn['AS02CQ07'].map({1: True, 2: False})

# Recorded slot, not label or payload, distinguishes repeated seed reports.
input_obs = _ecvma_input_observations(
    hh, srcn['AS02CQ02'], '../Data/NER_2014_ECVMA-II_v02_M_STATA8/ECVMA2_AS02CP1.dta', script_path=__file__)

df = pd.DataFrame({
    'input_obs':          input_obs.values,
    'i':                  hh.values,
    'input':              _input_labels(src['AS02CQ02'], input_map).values,
    'crop':               _crop_labels(srcn['AS02CQ04'], src['AS02CQ04'], crop_map).values,
    'u':                  _unit_labels(src['AS02CQ05B'], unit_map).values,
    'Quantity':           pd.to_numeric(srcn['AS02CQ05A'], errors='coerce').values,
    'Purchased':          purchased.values,
    'Quantity_purchased': pd.to_numeric(srcn['AS02CQ08A'], errors='coerce').values,
    'Unit_purchased':     _served_units(src['AS02CQ08B'].where(purchased.eq(True))).values,
    # GH #2395: the FCFA paid (monetary; currency._DEFAULT_MONETARY).
    'Value_purchased':    pd.to_numeric(srcn['AS02CQ08C'], errors='coerce').values,
})

df = _finish_plot_inputs(df, '2014-15')

assert df.index.is_unique, 'plot_inputs has repeated native input observations'
assert len(df) > 0, 'plot_inputs 2014-15 produced no rows'
to_parquet(df, 'plot_inputs.parquet')
