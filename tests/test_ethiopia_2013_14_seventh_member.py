"""Ethiopia 2013-14 plot_labor: the seventh member's days per week.

The post-planting file calls the column ``pp_s3q27_ca``; the post-harvest file
uses ``_ka`` after ``_z``.  The builder looked for ``pp_s3q27_ka`` and skipped
the member.
"""
import pandas as pd
import pytest

from lsms_library.countries.Ethiopia._ import ethiopia as eth


def test_the_seventh_member_reads_the_files_own_column():
    assert eth.labor_family_triples('pp_s3q27', 7)[-1] == ('pp_s3q27_y', 'pp_s3q27_z', 'pp_s3q27_ca')
    assert eth.labor_family_triples('ph_s10q02', 8)[-2:] == [
        ('ph_s10q02_y', 'ph_s10q02_z', 'ph_s10q02_ka'), ('ph_s10q02_ma', 'ph_s10q02_na', 'ph_s10q02_oa')]


def test_planting_days_of_member_seven_enter_the_family_sum():
    columns = eth.plot_labor_colmap('2013-14')
    pp = pd.DataFrame([dict(household_id2='a', holder_id='h', parcel_id=1, field_id=1,
                            pp_s3q03=1, pp_s3q27_y=7, pp_s3q27_z=2, pp_s3q27_ca=4)])
    actual = eth.plot_labor_for_wave('2013-14', pp, None, columns)
    family = actual.xs('family', level='source')
    assert family.PersonDays.tolist() == [8]
    assert family.Derivation.tolist() == ['::plot_labor::weeks-times-days']


@pytest.mark.requires_s3
@pytest.mark.parametrize('fn, stem, slots', [('sect3_pp_w2', 'pp_s3q27', 7), ('sect10_ph_w2', 'ph_s10q02', 8)])
def test_every_column_named_is_in_the_file(fn, stem, slots):
    from lsms_library.local_tools import get_dataframe
    from lsms_library.paths import countries_root
    raw = get_dataframe(str(countries_root() / f'Ethiopia/2013-14/Data/{fn}.dta'), convert_categoricals=False)
    assert {c for triple in eth.labor_family_triples(stem, slots) for c in triple} <= set(raw.columns)
