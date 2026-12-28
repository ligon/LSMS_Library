"""Check the two common coverage indicators and survey-specific answers."""

import pandas as pd
import pytest

import lsms_library as ll


def test_coverage_is_part_of_the_public_contract():
    feature = ll.Feature("employment_screens")
    assert {"OnRoster", "SectionPresent"} <= set(feature.columns)
    assert {
        "Burkina_Faso", "Ethiopia", "Malawi", "Mali", "Niger", "Nigeria", "Tanzania",
    } <= set(feature.countries)


@pytest.mark.requires_s3
def test_pooled_answers_separate_an_absent_section_from_an_unasked_field():
    """The two 2021–22 questionnaires have distinct annual work questions."""
    wave = ["2021-22"]
    fields = {"Ethiopia": "ET_s4q33b", "Mali": "EHCVM_s04q27"}
    people = ll.Feature("employment_screens")(list(fields), waves=wave)
    assert people.index.names == ["country", "t", "v", "i", "pid"]
    assert people.index.is_unique
    assert people.OnRoster.all()

    def comparison(frame):
        # Concatenating the countries unifies pandas' two string dtypes
        # (pd.NA or NaN as the missing sentinel). Normalize only those
        # index fields. Preserve every key and all answer dtypes.
        rows = frame.sort_index().reset_index()
        for key in frame.index.names:
            if isinstance(rows[key].dtype, pd.StringDtype):
                rows[key] = rows[key].astype("string")
        return rows

    for country, question in fields.items():
        native = ll.Country(country).employment_screens(waves=wave)
        own = people.xs(country, level="country").reorder_levels(native.index.names)
        columns = ["OnRoster", "SectionPresent", question]
        assert own.index.sort_values().equals(native.index.sort_values())
        pd.testing.assert_frame_equal(
            comparison(own[columns]), comparison(native[columns]),
        )
        other = next(q for q in fields.values() if q != question)
        assert own[other].isna().all()

    # A Section 1 answer can be present even when all of Section 4 is absent.
    mali = people.xs("Mali", level="country")
    absent = mali.loc[~mali.SectionPresent]
    assert len(absent) == 6335
    assert absent.EHCVM_s01q00aa.count() == 1995
    assert absent.EHCVM_s04q27.isna().all()
    assert mali.EHCVM_s04q27.eq(2).sum() == 22532
    assert people.xs("Ethiopia", level="country").Section4APresent.isna().all()
