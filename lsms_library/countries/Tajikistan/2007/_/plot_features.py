#!/usr/bin/env python
"""Build plot_features for Tajikistan 2007 (TLSS Round 1 + Sughd re-collection,
module 12a).

The land module is a genuine per-plot roster split across three subsections,
each keyed by (hhid, plotcode), with disjoint regular Round-1 (r1m12a*) and
re-collected Sughd (sm12a*) files (GH #2048):

  r1m12a1 + sm12a1 -- plots OWNED by the household     (3,685 + 187 = 3,872; Tenure=owned)
  r1m12a2 + sm12a2 -- plots RENTED/BORROWED IN         (  269 + 101 =   370; Tenure=rented_in)
  r1m12a3          -- plots RENTED/LENT OUT            (   20 +   0 =    20; Tenure=rented_out)

No sm12a3.dta file was distributed (although TLSS07HHQSE.pdf p. 70 includes
Part A3, rented-out land is rare: only 20 plots across 4,644 Round-1 HHs, 2 in
Sogd).  Note: sm12c2.dta is Module 12 Part C crops (3,180 crop rows), NOT
rented-out plots.

`plotcode` restarts at 1 within each subsection per household, so the same
(hhid, plotcode) appears in more than one subsection (231 collisions between
r1m12a1/a2 and 89 between sm12a1/a2).  We therefore tag plot_id with the tenure
flavour ("owned-1", "rented_in-1", ...).  In sm12a2.dta, one household records
two distinct rented-in plots (22 sotka carrot/rye rental fee vs 16 sotka wheat
sharecrop) both coded plotcode=4; within-subsection duplicates receive a "-2"
suffix ("rented_in-4", "rented_in-4-2") while leaving all unique keys
untouched.

Value-label casing differs between Round-1 files (uppercase SoilType and
LandTitleDocument; Title-case Irrigated) and Sughd files (all lowercase);
normalizing case yields exact 1:1 equivalence while preserving Round-1 values
bit-for-bit.

Per-subsection canonical columns:
  Area       q3  converted to HECTARES (canonical unit; GH #879).  TLSS
                  records land in sotka = 1/100 ha = 100 m^2, the standard
                  Tajik unit -> Area = q3 / 100, and AreaUnit is hardcoded
                  to 'sotka' as the PROVENANCE label of the native unit.
  SoilType   q4  (land kind: ANNUAL CROP LAND / TREE CROP LAND / PASTURE ...)
  Irrigated  q6 (a1, a2) / q5 (a3)   Yes/No -> bool
  Tenure         the subsection itself
  LandTitleDocument   a1 q9 only (certificate, sealed act, other documentation).

Single round -> single t = 2007.  `i = format_id(hhid)` matches the 2007
household_roster `i`.
"""
import pandas as pd

from lsms_library.local_tools import get_dataframe, to_parquet, format_id

t = '2007'
AREA_UNIT = 'sotka'  # TLSS land area is recorded in sotka (1/100 ha)
_TITLE_DOCUMENTS = {
    'CERTIFICATE': 'certificate',
    'ACT (SEALED DOCUMENT)': 'sealed_act',
    'SALES RECEIPT': 'sales_receipt',
    'NO DOCUMENTS': 'no_document',
    'OTHER': 'other_document',
}
_IRRIGATED_MAP = {'yes': True, 'no': False}


def build_plot_subsection(df, tenure, area, soil, irrig, title=None):
    """Extract one land subsection DataFrame into the canonical plot_features shape."""
    out = pd.DataFrame(index=df.index)
    out['i'] = df['hhid'].apply(format_id)
    # tenure-tagged plot identity (plotcode restarts per subsection);
    # disambiguate any duplicate (i, plotcode) within a subsection (e.g. sm12a2).
    base_id = tenure + '-' + df['plotcode'].astype('Int64').astype(str)
    dup_seq = out.groupby(['i', base_id], sort=False).cumcount()
    out['plot_id'] = base_id.where(dup_seq == 0, base_id + '-' + (dup_seq + 1).astype(str))

    # Canonical schema: Area in HECTARES, AreaUnit the provenance label of
    # the original native unit (lsms_library/data_info.yml, GH #879).
    # TLSS records land in sotka = 1/100 ha, so divide by 100.
    out['Area'] = pd.to_numeric(df[area], errors='coerce').astype(float) / 100.0
    out['AreaUnit'] = AREA_UNIT
    out['Tenure'] = tenure
    out['LandTitleDocument'] = (
        df[title].astype('string').str.strip().str.upper().replace(_TITLE_DOCUMENTS)
        if title else pd.NA
    )
    soil_clean = df[soil].astype('string').str.strip().str.upper()
    out['SoilType'] = soil_clean.where(soil_clean.notna() & ~soil_clean.isin(['', 'NAN']), pd.NA)
    out['Irrigated'] = (
        df[irrig].astype('string').str.strip().str.lower().map(_IRRIGATED_MAP).astype('boolean')
    )
    return out


def _subsection(fn, tenure, area, soil, irrig, title=None):
    """Read one land subsection file and extract canonical plot_features columns."""
    return build_plot_subsection(get_dataframe(fn), tenure, area, soil, irrig, title=title)


def build_plot_features(pieces, *, wave=t):
    """Concatenate subsection pieces into the canonical (t, i, plot_id) frame."""
    df = pd.concat(pieces, axis=0, ignore_index=True)
    df['t'] = wave
    df = df.set_index(['t', 'i', 'plot_id'])

    assert df.index.is_unique, f"Non-unique (t, i, plot_id) in plot_features {wave}"
    assert len(df) > 0, f"plot_features {wave} produced no rows"
    return df


if __name__ == '__main__':
    pieces = [
        _subsection('../Data/r1m12a1.dta', 'owned',
                    area='m12a1q3', soil='m12a1q4', irrig='m12a1q6',
                    title='m12a1q9'),
        _subsection('../Data/sm12a1.dta', 'owned',
                    area='m12a1q3', soil='m12a1q4', irrig='m12a1q6',
                    title='m12a1q9'),
        _subsection('../Data/r1m12a2.dta', 'rented_in',
                    area='m12a2q3', soil='m12a2q4', irrig='m12a2q6'),
        _subsection('../Data/sm12a2.dta', 'rented_in',
                    area='m12a2q3', soil='m12a2q4', irrig='m12a2q6'),
        _subsection('../Data/r1m12a3.dta', 'rented_out',
                    area='m12a3q3', soil='m12a3q4', irrig='m12a3q5'),
    ]
    df = build_plot_features(pieces, wave=t)
    to_parquet(df, 'plot_features.parquet')
