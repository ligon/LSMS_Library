#!/usr/bin/env python
"""Panama 2008 food_acquired -> canonical long form.

Index   : (t, i, j, u, s)   -- NO `v` (joined from sample() at API time)
Columns : [Quantity, Expenditure, Price, Derivation]
i = household (hogar), j = harmonized food item, u = native unit,
s in {purchased, produced, inkind, other} (transformations.S_VALUES).

Source: 2008/Data/05alimentos.dta (Section 11A food, one row per
household x food item).  Per item:

  Purchases (last 15 days):
    s11a6a = quantity bought                 -> Quantity (s='purchased')
    s11a6b = unit code (numeric)             -> u
    s11a6c = total comprado (total paid)     -> Expenditure (s='purchased')
  The form asks no price (question 6: quantity, unit, total paid), so
  Price = Expenditure / Quantity of the served row, and `Derivation` says so
  (GH #1700; ../../_/derivations.yml).

  Acquisition WITHOUT purchase (last 15 days):
    s11a10a = quantity obtained (15 days)    -> Quantity
    s11a10b = unit code (numeric)            -> u
  The SOURCE of the non-purchased quantity is the yes/no flag block:
    s11a11a = producción propia (own production) -> s='produced'
    s11a11b = regalo o donación (gift)           -> s='inkind'
    s11a11c = parte del pago (part of payment)   -> s='other'
    s11a11d = del negocio (own business)         -> s='other'
  One canonical row per flagged source.

NOTE on recall periods (round-1 refuting defect): s11a9a is the MONTHLY
recall of the same home-consumption quantity (parallels 1997 ga109a /
2003 gai09a) and overlaps the 15-day s11a10a; summing both double-counts.
We use ONLY s11a10a so the non-purchased quantity shares the 15-day recall
basis of purchased s11a6a.  s11a10a is NOT 'produced' wholesale: it is total
non-purchased acquisition; the split is driven by the s11a11* source flags.
"""
import contextlib
from pathlib import Path

import numpy as np
import pandas as pd

from lsms_library.local_tools import (df_from_orgfile, format_id,
                                       get_dataframe, to_parquet)

t = '2008'

PRICE_KEY = 'Panama::food_acquired::price-total-paid-over-quantity'

# Codes from the Stata value labels on s11a6b/s11a10b.
UNIT_CODE = {12: 'gallon', 13: 'gram', 20: 'pound', 21: 'liter',
             27: 'ounce', 39: 'unit', 41: 'milliliter'}

# Non-purchased source flags.  1 = yes (sí), 2 = no.
FLAG_TO_S = {'s11a11a': 'produced',   # producción propia
             's11a11b': 'inkind',     # regalo o donación
             's11a11c': 'other',      # parte del pago
             's11a11d': 'other'}      # del negocio


def decode_unit(code):
    try:
        return UNIT_CODE.get(int(code), pd.NA)
    except (ValueError, TypeError):
        return pd.NA


def harmonize_item(label, item_map):
    if pd.isna(label) or str(label).strip().lower() in ('', 'nan'):
        return pd.NA
    return item_map.get(str(label).strip(), pd.NA)


def derive_price(expenditure: pd.Series, quantity: pd.Series) -> pd.Series:
    """Total paid divided by total quantity; NaN where that is not a number."""
    price = expenditure.astype('float64') / quantity.astype('float64')
    return price.where(np.isfinite(price), np.nan)


def aggregate_food_acquired(out: pd.DataFrame) -> pd.DataFrame:
    """Sum purchases and acquisitions per ``(t, i, j, u, s)``, then price them.

    Several source lines can share a key: ``producto`` 81, 82 and 83 are all
    ``Otros``.  Their ``Price`` is total paid over total quantity (GH #1700,
    ruling @ligon 2026-12-31), not the mean of the lines' ratios.
    """
    out = out[out['j'].notna()].copy()
    out['u'] = out['u'].astype('string')

    # Coerce value columns to plain float64 (defensive against arrow-backed dtypes).
    for c in ['Quantity', 'Expenditure']:
        out[c] = pd.to_numeric(out[c], errors='coerce').astype('float64')

    # Zero amounts are "reported nothing" -> treat as missing.
    out.loc[out['Quantity'] == 0, 'Quantity'] = np.nan
    out.loc[out['Expenditure'] == 0, 'Expenditure'] = np.nan

    # Value-only convention (food-acquired skill / GhanaLSS): a purchase with a
    # monetary value but no physical quantity/unit is carried as u='Value' with
    # Quantity = Expenditure, so the framework can still sum it.
    value_only = (out['Quantity'].isna() & out['u'].isna()
                  & out['Expenditure'].notna())
    out.loc[value_only, 'u'] = 'Value'
    out.loc[value_only, 'Quantity'] = out.loc[value_only, 'Expenditure']

    # Drop rows that carry no amount at all.
    out = out[out['Quantity'].notna() | out['Expenditure'].notna()]

    idx = ['t', 'i', 'j', 'u', 's']
    # Vectorised reducers, not per-group lambdas (GH #905): sum keeps min_count=1
    # so an all-NaN group stays NaN; the cython sum may differ from an in-order
    # Series.sum by a few ULP (<= 4, pinned by
    # tests/test_gh905_vectorised_min_count_sum.py; max 2 measured).
    _g = out.groupby(idx, dropna=False)
    out = _g[['Quantity', 'Expenditure']].sum(min_count=1)
    out = out.dropna(how='all')

    # Only purchases are paid for.  A u='Value' row already says in its index
    # that Quantity is money (Price is 1.0 there), so it takes no key.
    purchased = out.index.get_level_values('s') == 'purchased'
    out['Price'] = derive_price(out['Expenditure'], out['Quantity']).where(purchased)
    by_value = out.index.get_level_values('u').isin(['Value'])
    out['Derivation'] = pd.Series(pd.NA, index=out.index, dtype='string').mask(
        out['Price'].notna() & ~by_value, PRICE_KEY)
    return out


def build_food_acquired(df: pd.DataFrame, prod_text: pd.Series,
                        item_map: dict[str, str]) -> pd.DataFrame:
    """Build canonical Panama 2008 ``food_acquired`` from raw ``05alimentos``."""
    cols = ['hogar', 'producto',
            's11a6a', 's11a6b', 's11a6c',          # purchased
            's11a10a', 's11a10b',                   # non-purchased (15d)
            's11a11a', 's11a11b', 's11a11c', 's11a11d']  # source flags
    df = df.loc[:, cols].copy()

    # Numeric amounts.  Sentinel 99999 == missing; 0 amounts treated as missing.
    for c in ['s11a6a', 's11a6c', 's11a10a']:
        df[c] = pd.to_numeric(df[c], errors='coerce')
        df.loc[df[c] >= 99999, c] = np.nan

    df['u_bought'] = df['s11a6b'].apply(decode_unit)
    df['u_obtained'] = df['s11a10b'].apply(decode_unit)

    df['i'] = df['hogar'].apply(format_id)
    df['j'] = prod_text.apply(lambda label: harmonize_item(label, item_map)).values

    # --- build canonical rows --------------------------------------------------
    records = []

    # Purchased rows
    buy = df.loc[df['s11a6a'].notna() | df['s11a6c'].notna(),
                 ['i', 'j', 'u_bought', 's11a6a', 's11a6c']].copy()
    buy = buy.rename(columns={'u_bought': 'u', 's11a6a': 'Quantity',
                              's11a6c': 'Expenditure'})
    buy['s'] = 'purchased'
    records.append(buy)

    # Non-purchased rows split by source flags.  1 = yes (sí), 2 = no.
    obtained = df.loc[df['s11a10a'].notna() & (df['s11a10a'] > 0)].copy()
    for flag, s in FLAG_TO_S.items():
        sub = obtained.loc[obtained[flag] == 1,
                           ['i', 'j', 'u_obtained', 's11a10a']].copy()
        if sub.empty:
            continue
        sub = sub.rename(columns={'u_obtained': 'u', 's11a10a': 'Quantity'})
        sub['Expenditure'] = np.nan
        sub['s'] = s
        records.append(sub)

    # Obtained quantity with no flag -> default 'produced' (small residual).
    flagset = pd.Series(False, index=obtained.index)
    for flag in FLAG_TO_S:
        flagset = flagset | (obtained[flag] == 1)
    unflagged = obtained.loc[~flagset, ['i', 'j', 'u_obtained', 's11a10a']].copy()
    if not unflagged.empty:
        unflagged = unflagged.rename(columns={'u_obtained': 'u',
                                              's11a10a': 'Quantity'})
        unflagged['Expenditure'] = np.nan
        unflagged['s'] = 'produced'
        records.append(unflagged)

    out = pd.concat(records, ignore_index=True)
    out['t'] = t
    return aggregate_food_acquired(out)


def read_source() -> tuple[pd.DataFrame, pd.Series, dict[str, str]]:
    """The food file, its product text, and the 2008 item labels."""
    # Read numerically: producto/units/flags are all numeric codes here.
    df = get_dataframe('../Data/05alimentos.dta', convert_categoricals=False)

    # The harmonize_food '2008' column holds the lower-case product TEXT; decode the
    # numeric producto code to text first via the source value labels.
    dfc = get_dataframe('../Data/05alimentos.dta', convert_categoricals=True)
    prod_text = dfc['producto'].astype(str).str.strip()

    # GH #783: the vocabulary moved out of the standalone food_items.org into
    # _/categorical_mapping.org as `harmonize_food` -- the only file
    # Country.categorical_mapping opens, so labels= can now see it too.
    # name= is REQUIRED: that file holds several tables and df_from_orgfile's
    # name=None means 'the first table in the file'.
    food_items = df_from_orgfile('../../_/categorical_mapping.org', name='harmonize_food')
    food_items = food_items.loc[:, ['Preferred Label', t]]
    food_items[t] = food_items[t].astype(str).str.strip()
    food_items = food_items.replace(['', '---', 'nan'], pd.NA).dropna()
    item_map = dict(zip(food_items[t], food_items['Preferred Label'].str.strip()))
    return df, prod_text, item_map


def inputs_price(wave: str = t) -> pd.DataFrame:
    """The raw purchase lines behind every keyed Price (registry ``inputs``).

    One row per source line, indexed like the served table, so a key with
    several lines appears several times.
    """
    if str(wave) != t:
        raise ValueError(f'{PRICE_KEY} is a {t} derivation, not {wave!r}')
    with contextlib.chdir(Path(__file__).resolve().parent):
        df, prod_text, item_map = read_source()
    served = build_food_acquired(df, prod_text, item_map)
    keyed = served.index[served['Derivation'].notna()]
    index = pd.MultiIndex.from_arrays(
        [np.full(len(df), t), df['hogar'].map(format_id),
         prod_text.map(lambda label: harmonize_item(label, item_map)),
         df['s11a6b'].map(decode_unit).astype('string'),
         np.full(len(df), 'purchased')], names=keyed.names)
    lines = df[['hogar', 'producto', 's11a6a', 's11a6b', 's11a6c']].set_axis(index)
    return lines[index.isin(keyed)]


def main() -> None:
    out = build_food_acquired(*read_source())
    to_parquet(out, 'food_acquired.parquet')


if __name__ == '__main__':
    main()
