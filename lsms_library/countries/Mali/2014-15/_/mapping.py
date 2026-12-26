import os
from pathlib import Path as _Path

import numpy as np
import pandas as pd
from lsms_library.local_tools import all_dfs_from_orgfile, get_formatting_functions as _get_formatting_functions
from lsms_library.missing_codes import separate_amount

# Bind the helper to this config tree by its exact path, as Burkina Faso 2014 does.
_eaci14_i = _get_formatting_functions(
    _Path(__file__).resolve().parents[2] / '_' / 'mali.py',
    '_mali_eaci_namespace')['eaci14_i']


def i(value):
    '''2014-15 household id, NAMESPACED: ``'EACI14_' + grappe + '0' + menage``.

    GH #1494.  Overrides the country ``i`` for every YAML table of this wave.
    See ``mali.EACI14_PREFIX``.
    '''
    return _eaci14_i(value)


def housing(df):
    """Mark explicit missing material codes before clearing their labels."""
    out = df.copy()
    for name in ('Roof', 'Floor'):
        # Tier A keeps these categorical labels. A blank question has no
        # observed answer or code, so its indicator also stays missing.
        answer = df[name].astype('string').str.strip().replace('', pd.NA)
        coded = answer.eq('Manquant').astype('boolean')
        out[name + 'MissingCode'] = coded
        out[name] = df[name].where(coded.eq(False))
    return out


# GH #380 (Phase 3 audit, 2026-06-07): the EACI 2014-15 Section 13
# consumption module records quantity PER ACQUISITION SOURCE, not as a
# single total.  Confirmed from the .dta variable labels:
#   s13q02   "A consommé le produit au cours des 7 derniers jours"   -> Oui/Non gate (value labels {1:Oui,2:Non}); NOT a quantity
#   s13q03a  "Quantité totale ... consommé ... acheté"               -> purchased quantity  (unit s13q03b)
#   s13q03c  "Valeur de cette quantité ... acheté"                   -> purchased value     (Expenditure)
#   s13q04a  "Quantité totale ... consommé ... propre production"    -> produced quantity   (unit s13q04b)
#   s13q05a  "Quantité totale ... consommé ... reçu en cadeau,... troc" -> in-kind quantity (unit s13q05b)
# Empirically s13q03a is purchased-only (in 307/2664 co-occurring rows
# purchased < produced, impossible for a total), so the EHCVM
# food_acquired_to_canonical (purchased = total - produced) does NOT
# apply.  Instead, food_acquired(df) below melts the three streams
# directly onto the canonical s axis {purchased, produced, inkind}.


def _unit_canonicalizer():
    '''Build a Code -> Preferred Label dict from the Mali country-level
    `u` table (categorical_mapping.org, the canonical
    Code|Preferred Label|<per-wave> unit table), mirroring the by-name
    auto-application of that table the EHCVM waves get on their `u`
    index level.  The key column comes from the library's one resolver
    (`country._categorical_key_column`, GH #928): the table's `#+key:`
    if it declares one, else the first column that is neither
    `Preferred Label` nor another reserved curation column -- today
    `Code` (the raw source label).  Best-effort: returns an identity
    (empty) map if the org file or table is unavailable, so the melt
    never crashes on it -- but a malformed `#+key:` declaration is NOT
    unavailability and raises.  Unmatched unit labels pass through
    unchanged, exactly as `.replace()` does.
    '''
    from pathlib import Path

    from lsms_library.country import _categorical_key_column
    from lsms_library.local_tools import _matches_packaged_categorical_file

    org = Path(os.path.join(os.path.dirname(__file__), '..', '..', '_',
                            'categorical_mapping.org'))
    packaged_level = Path('countries') / 'Mali' / '_'
    encoding = ('utf-8' if _matches_packaged_categorical_file(
        org, org.parent, packaged_level) else None)
    try:
        tables = all_dfs_from_orgfile(org, to_numeric=False, encoding=encoding)
    except (OSError, ValueError):
        return {}
    tbl = tables.get('u')
    if tbl is None:
        tbl = tables.get('unit')
    if tbl is None or 'Preferred Label' not in tbl.columns:
        return {}
    key = _categorical_key_column(tbl)
    if key is None:
        return {}
    return (tbl.set_index(key)['Preferred Label']
            .astype(str).str.strip().to_dict())


def food_acquired(df):
    '''Melt the three EACI 2014-15 acquisition streams into canonical
    long form (GH #380).

    Input (post-grab, post-concat of EACIALI_p1/p2): index
    ``(t, v, visit, i, j)`` with columns ``QuantityPurchased`` /
    ``UnitPurchased`` / ``ExpenditurePurchased`` /
    ``QuantityProduced`` / ``UnitProduced`` / ``QuantityInkind`` /
    ``UnitInkind``.

    Output: index ``(t, v, i, j, u, s)`` with columns
    ``Quantity`` and ``Expenditure``; ``s`` in
    ``{purchased, produced, inkind}``.  Only the purchased stream carries
    an Expenditure (value); produced / in-kind are quantity-only (NaN
    Expenditure), matching the EHCVM canonical contract.

    EACI asks the same households about seven days in each of two
    passages. The public series combines both, with 14 days of declared
    exposure (GH #851). Dropping ``visit`` here leaves the existing
    country reducer to sum contributions on the canonical index.
    '''
    work = df.reset_index()
    if 'visit' in work.columns:
        work = work.drop(columns=['visit'])

    base = ['t', 'v', 'i', 'j']  # 'i' expands to (grappe, menage) already flattened
    base = [c for c in base if c in work.columns]

    unit_map = _unit_canonicalizer()

    def _stream(source, qty_col, unit_col, exp_col=None):
        cols = base + [qty_col, unit_col] + ([exp_col] if exp_col else [])
        sub = work[cols].copy()
        sub = sub.rename(columns={qty_col: 'Quantity', unit_col: 'u'})
        if exp_col:
            sub = sub.rename(columns={exp_col: 'Expenditure'})
        else:
            sub['Expenditure'] = np.nan
        sub['s'] = source
        # Canonicalize unit labels (Kg, Litre, ...) via the country `unit`
        # table; unmatched labels (e.g. Gramme, Centilitre, Sac large)
        # pass through unchanged.
        sub['u'] = sub['u'].astype('string').str.strip()
        if unit_map:
            sub['u'] = sub['u'].replace(unit_map)
        # Drop empty rows: keep a stream row only if it carries a positive
        # quantity OR (purchased only) a positive expenditure.
        # The missing quantity codes (GH #2020: 9999, 9999.9 and its float32
        # form in s13q03a/04a/05a) and the purchased amount code (GH #1594:
        # 99,999,999 in s13q03c) are decoded at the read (GH #1983,
        # Mali/_/missing_codes.yml), so a coded field arrives missing here.
        quantity = pd.to_numeric(sub['Quantity'], errors='coerce')
        sub['Quantity'] = quantity
        amount = pd.to_numeric(sub['Expenditure'], errors='coerce')
        qpos = quantity.fillna(0) > 0
        epos = amount.fillna(0) > 0
        # GH #2020 ruling (@ligon, 2026-12-18): a purchase whose quantity is a
        # missing code, paid 0, on a recorded unit still says the item was
        # consumed.  Its code made it eligible before the read-time decode;
        # keep it (served as before: u='Value', Expenditure 0).  Only the
        # purchased stream has an amount.  In 2014-15 these are exactly the
        # 21 coded lines: the 381 other zero-amount lines with a blank
        # quantity have no unit (ledger 1983, sections 9.4 and 10.3).
        zero_bill = quantity.isna() & amount.eq(0) & sub['u'].notna()
        eligible = qpos | epos | zero_bill
        if exp_col == 'ExpenditurePurchased':
            # pair: separate-amount.  A bill without a quantity must not
            # inflate another passage's price under the same reported unit.
            sub = separate_amount(sub)
        return sub[eligible]

    purchased = _stream('purchased', 'QuantityPurchased', 'UnitPurchased',
                        'ExpenditurePurchased')
    produced = _stream('produced', 'QuantityProduced', 'UnitProduced')
    inkind = _stream('inkind', 'QuantityInkind', 'UnitInkind')

    out = pd.concat([purchased, produced, inkind], ignore_index=True)
    out['Quantity'] = pd.to_numeric(out['Quantity'], errors='coerce')
    out['Expenditure'] = pd.to_numeric(out['Expenditure'], errors='coerce')
    out = out.set_index(base + ['u', 's'])[['Quantity', 'Expenditure']]
    return out


def interview_date(df):
    # Int_t arrives already parsed (GH #1045: `datetime:` spec in data_info.yml).
    df['visit'] = df.groupby(level='i')['Int_t'].rank(method='first').astype(int).astype(str)
    df = df.set_index('visit', append=True)
    return df
