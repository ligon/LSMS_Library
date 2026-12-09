"""A missing Uganda parcel certificate is neither a No nor an ownership claim."""
import ast
from pathlib import Path

import pandas as pd

import lsms_library as ll
from lsms_library.local_tools import get_formatting_functions


def test_stock_uganda_plot_roles_keep_missing_certificate_neutral(monkeypatch):
    uga = Path(ll.__file__).resolve().parent / "countries" / "Uganda"
    wave = "2015-16"
    driver = uga / wave / "_"
    monkeypatch.chdir(driver)  # Use the ordinary Wave recipe's mapping paths.
    maps = {}
    for node in ast.parse((driver / "plot_features.py").read_text()).body:
        if not isinstance(node, ast.Assign) or len(node.targets) != 1:
            continue
        target = node.targets[0]
        if isinstance(target, ast.Name) and target.id in {"colmap_2a", "colmap_2b"}:
            assert isinstance(node.value, ast.Call) and node.value.func.id == "dict"
            maps[target.id] = {kw.arg: ast.literal_eval(kw.value) for kw in node.value.keywords}
    assert set(maps) == {"colmap_2a", "colmap_2b"}
    a, b = maps["colmap_2a"], maps["colmap_2b"]
    helper = get_formatting_functions(uga / "_" / "uganda.py", "_uganda_plot_flags")[
        "plot_features_for_wave"
    ]

    def parcel_source(fields, acquired, certificates=None):
        n = len(acquired)
        raw = {fields["hhid"]: ["H0012345"] * n, fields["parcel_id"]: range(1, n + 1),
               fields["acquire"]: pd.array(acquired, dtype="Int64"),
               fields["area_est"]: [2.0] * n}
        if certificates is not None:
            raw[fields["certificate"]] = pd.array(certificates, dtype="Int64")
        return pd.DataFrame(raw)

    assert "certificate" not in b
    owned = parcel_source(a, [3, 3, 3, 3, 5, 5, 1, None, None, 1],
                          [1, 4, 9, None, None, 9, None, 2, 3, 4])
    rights = parcel_source(b, [1, None])
    absent_acquisition = parcel_source(b, [None]).drop(columns=b["acquire"])
    absent_acquisition[b["parcel_id"]] = 3
    result = pd.concat([
        helper(wave, owned, None, a),
        helper(wave, None, rights, b),
        helper(wave, None, absent_acquisition, b),
    ])
    index = pd.MultiIndex.from_tuples(
        [(wave, "H0012345", f"{i}_A") for i in range(1, 11)]
        + [(wave, "H0012345", f"{i}_B") for i in range(1, 4)],
        names=["t", "i", "plot_id"],
    )
    expected = pd.DataFrame({
        "PlotCertificate": pd.array([
            True, False, None, None, None, None, None, True, True, False, None, None, None,
        ], dtype="boolean"),
        "PlotOwned": pd.array([
            True, False, False, False, None, None, True, True, True, True, False, None, False,
        ], dtype="boolean"),
    }, index=index)
    pd.testing.assert_frame_equal(result[list(expected)], expected, check_exact=True)
    assert result.index.is_unique
    assert result["Area"].tolist() == result["SelfReportedArea"].tolist()
