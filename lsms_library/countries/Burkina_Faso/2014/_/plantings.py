"""Burkina Faso EMC, 2014/15 crop roster. Keep the Y02 ordinal as in #824."""
import pandas as pd

from lsms_library.countries.Burkina_Faso._.burkina_faso import emc_i
from lsms_library.ehcvm_plantings import finish, planting_lines, read_roster
from lsms_library.local_tools import get_categorical_mapping, to_parquet
from mapping import emc_crop_labels, emc_crop_lines, emc_plot_ids


codes, labels = read_roster('../Data/emc2014_agri_caracteristiques_cultures.dta')
keep = emc_crop_lines(codes)
# The shared harvest check predates the planting share question.
if codes.loc[~keep, 'Y05'].notna().any():
    raise ValueError('Burkina Faso EMC plantings: Y05 share without a Y01 crop line')
rows = codes.loc[keep]
food = get_categorical_mapping(tablename='harmonize_food', idxvars='Original Label',
                               **{'Preferred Label': 'Preferred Label'})
lines = planting_lines(
    rows, labels.loc[keep], wave='2014', section='Y', season='2014/15',
    household=pd.Series([emc_i(g, h) for g, h in zip(rows.zd, rows.menage)], index=rows.index),
    plot=emc_plot_ids(rows.Y02), crop=emc_crop_labels(labels.loc[keep, 'Y04B'], rows.Y04B, food),
    crop_code='Y04B', stand='Y03', share='Y05', line='Y01')
lines['PlotOrdinal99'] = rows.Y02.eq(99).astype('boolean')
lines['PassageCode'] = rows.A6.astype('Int64')
to_parquet(finish(lines, country='Burkina_Faso'), 'plantings.parquet')
