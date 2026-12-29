"""Reported household inputs from ECVMA2011-12 sections2C and3C.

2C covers rainy-season inputs;3C asks the2010/11 dry window. Each has its
OWN application gate, roster slots, crop and native unit. Transport reported
amounts verbatim under2011-12, but for the answers listed below; no cycle
scaling, parcel allocation or annual comparability is inferred. In3C,05b is the
unit and08b is TOTALFCFA, never a unit/factor. See ledger1529-niger-native3c §§2–5 and NigerCONTENTS.

08b, "Montant (En FCFA)" ("valeur totale des intrants achetés, y compris les
paiements en nature"), is Value_purchased on the row of its own line (GH #2395):
as recorded, blank missing, zero zero, never a reason to serve a row. The code
999,999 of 2C is decoded at the read (_/missing_codes.yml). 08a has no unit of
its own: the form asks for the unit of use, 05b, and records nothing, so this
wave serves no Unit_purchased. Section 3D is other costs
(farm_cost_operands.py), not these payments.

The dry season is the EARLIER one: 3C is December 2010 to May 2011, 2C the rains
of 2011, though 2C comes first on the form. Answers served as missing, each under
a key in Derivation (niger.ecvma_2011_input_rulings; NigerCONTENTS, 2026-12-24):
- a purchase of the same input (for seed, the same crop, on any line) filed with the
  same numbers in both seasons stays on its 3C line; the 2C line loses 08a and 08b,
  and keeps its Purchased;
- where the quantity used and its unit are the same too, the 2C line loses 05a as
  well.  Its row, input, crop and unit stay;
- an 08a that is the code of the line's unit, or 99, is missing (GH #2475).
  This rule affects the quantity bought alone.
- a quantity used (05a) of 99 is missing on 14 verified lines (niger.derive_quantity_used_99).
  Five carry both quantity keys. Each keeps the payment in 08b.
"""
from pathlib import Path

import pandas as pd

from lsms_library.local_tools import get_dataframe, get_formatting_functions, to_parquet

# Bind the country helper named by this Wave's cache key (ledger GH #1742).
_country = get_formatting_functions(
    Path(__file__).absolute().parents[2] / '_' / 'niger.py', 'niger')
niger_i = _country['i']
_input_maps = _country['_input_maps']
_input_labels = _country['_input_labels']
_crop_maps = _country['_crop_maps']
_crop_labels = _country['_crop_labels']
_unit_labels = _country['_unit_labels']
_finish_plot_inputs = _country['_finish_plot_inputs']
_ecvma_input_observations = _country['_ecvma_input_observations']
ecvma_2011_input_rulings = _country['ecvma_2011_input_rulings']
check_ecvma_2011_input_rulings = _country['check_ecvma_2011_input_rulings']
withhold_ecvma_2011_answers = _country['withhold_ecvma_2011_answers']


# Own source names bind the numeric prefix; never borrow another module's
# slot/unit meanings or give one source's sidecar reference to the other.
_INPUT_SOURCES = {
    '../Data/NER_2011_ECVMA_v01_M_Stata8/ecvmaas2c_p1.dta': 'as02cq',
    '../Data/NER_2011_ECVMA_v01_M_Stata8/ecvmaas3c_p1.dta': 'as03cq',
}


def _build_input_source(src, srcn, *, source_path, input_map, unit_map, crop_map, rulings=None):
    """Map one source-local labeled/numeric pair with existing native helpers.

    No source getter, map loader or writer runs here. The observation helper
    reads the declared sidecar only. Callers retain full original raw inputs;
    this output follows the existing explicit-Yes observed-row eligibility.
    Input frames are not modified. Mapping categorical labels is unchanged;
    category-card dictionaries alone do not prove reader decode fidelity.
    `rulings` (key -> lines of the source) are the answers served as missing;
    without them every answer is as recorded.
    """
    p = _INPUT_SOURCES[source_path]
    if not src.index.equals(srcn.index):
        raise ValueError('Niger input labeled/numeric source rows must align')
    applied = srcn[p + '03'] == 1
    src = src[applied.values]
    srcn = srcn[applied.values]
    hh = srcn['hid'].apply(lambda x: niger_i(x) if pd.notna(x) else pd.NA)
    purchased = srcn[p + '07'].map({1: True, 2: False})
    input_obs = _ecvma_input_observations(
        hh, srcn[p + '02'], source_path, script_path=__file__)
    df = pd.DataFrame({
        'input_obs': input_obs.values,
        'i': hh.values,
        'input': _input_labels(src[p + '02'], input_map).values,
        'crop': _crop_labels(srcn[p + '04'], src[p + '04'], crop_map).values,
        'u': _unit_labels(src[p + '05b'], unit_map).values,
        'Quantity': pd.to_numeric(srcn[p + '05a'], errors='coerce').values,
        'Purchased': purchased.values,
        'Quantity_purchased': pd.to_numeric(srcn[p + '08a'], errors='coerce').values,
        # GH #2395: the FCFA paid (monetary; currency._DEFAULT_MONETARY).
        'Value_purchased': pd.to_numeric(srcn[p + '08b'], errors='coerce').values,
    })
    if rulings is not None:
        df = withhold_ecvma_2011_answers(
            df, {key: lines[applied.values].to_numpy() for key, lines in rulings.items()})
    return _finish_plot_inputs(df, '2011-12')


def main():
    # Literal getter paths keep each new declared sidecar visible to source
    # discovery/fingerprinting. Reuse the current sanctioned reader unchanged.
    rainy = get_dataframe(
        '../Data/NER_2011_ECVMA_v01_M_Stata8/ecvmaas2c_p1.dta',
        convert_categoricals=True)
    rainy_n = get_dataframe(
        '../Data/NER_2011_ECVMA_v01_M_Stata8/ecvmaas2c_p1.dta',
        convert_categoricals=False)
    dry = get_dataframe(
        '../Data/NER_2011_ECVMA_v01_M_Stata8/ecvmaas3c_p1.dta',
        convert_categoricals=True)
    dry_n = get_dataframe(
        '../Data/NER_2011_ECVMA_v01_M_Stata8/ecvmaas3c_p1.dta',
        convert_categoricals=False)
    input_map, unit_map, _ = _input_maps()
    crop_map, _ = _crop_maps()
    rulings = ecvma_2011_input_rulings(rainy_n, dry_n)
    check_ecvma_2011_input_rulings(rulings)
    sources = [
        _build_input_source(rainy, rainy_n,
            source_path='../Data/NER_2011_ECVMA_v01_M_Stata8/ecvmaas2c_p1.dta',
            input_map=input_map, unit_map=unit_map, crop_map=crop_map, rulings=rulings['2C']),
        _build_input_source(dry, dry_n,
            source_path='../Data/NER_2011_ECVMA_v01_M_Stata8/ecvmaas3c_p1.dta',
            input_map=input_map, unit_map=unit_map, crop_map=crop_map, rulings=rulings['3C']),
    ]
    # Empty native frames can carry different index dtypes. Preserve the sole
    # contributing component exactly; both sources were already read/built.
    nonempty = [frame for frame in sources if len(frame) > 0]
    df = pd.concat(nonempty) if len(nonempty) > 1 else (nonempty or sources)[0]
    assert df.index.is_unique, 'plot_inputs has repeated native input observations'
    assert len(df) > 0, 'plot_inputs 2011-12 produced no rows'
    to_parquet(df, 'plot_inputs.parquet')


if __name__ in ('__main__', '<run_path>'):
    main()
