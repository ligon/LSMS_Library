"""Generated stock ordinary Tanzania plot writers. No survey-source inputs."""
from contextvars import Context
import hashlib
import json

import pytest

from lsms_library import _country_publication, country
from tests.test_gh1196_parquet_index_policy import _exact
from tests.test_gh1831_tanzania_livestock_publication import _receipt
from tests import test_gh1831_tanzania_plot_publication as plots
from tests import test_gh1831_tanzania_plot_features_publication as features
from tests.test_gh1831_tanzania_plot_publication import stock as plot_stock
from tests.test_gh1831_tanzania_plot_features_publication import stock as features_stock

pytestmark = plots.pytestmark

ALL = plots.OLD + plots.MODERN
MIXED = [plots.OLD[0], plots.MODERN[0]]

def _default(table):
    return getattr(plots._fresh(), table)(currency=None)

def _sig(receipt):
    key, coverage, inode, data = receipt
    return dict(key=key, waves=coverage, inode=inode, sha256=hashlib.sha256(data).hexdigest())

@pytest.mark.parametrize("table, repo_mode", [
    pytest.param("plot_inputs", False, id="inputs-manual"),
    pytest.param("plot_labor", False, id="labor-manual"),
    # plot_features left this group in GH #2097: 2008-15 now produces it.
    # test_gh1831_tanzania_plot_features_publication covers its owned 2008-15 leaf.
    pytest.param("plot_inputs", True, id="inputs-no-stage"),
])
def test_late_mixed_keeps_six_visit_file(table, repo_mode, tmp_path, monkeypatch, request, caplog):
    assert _country_publication.supports_cooperative_publication()
    is_features = table == "plot_features"
    configs, tz = request.getfixturevalue("features_stock" if is_features else "plot_stock")
    if repo_mode:
        (configs / ".dvc").mkdir()
        (configs / ".dvc/config").write_text("[core]\n    no_scm = true\n    analytics = false\n")
        from dvc.repo import Repo
        with Repo(configs) as repo:
            assert not repo.index.stages
    else:
        assert not (configs / ".dvc").exists()
    model = plots._fresh()
    assert model.file_path == tz and model.waves == ALL
    assert [model[w].wave_folder for w in ALL] == ["2008-15"] * 4 + plots.MODERN
    assert [w for w in ALL if table in model[w].data_scheme] == plots.MODERN
    assert not (tz / "2008-15" / "_" / f"{table}.py").exists()
    assert not model._resolve_materialize_stages(table, ALL)
    with plots._managed(tmp_path, monkeypatch, table, "independent-wide") as target:
        wide_ref = _default(table)
        assert _receipt(target)[1] == ALL
    with plots._managed(tmp_path, monkeypatch, table, "independent-mixed") as target:
        mixed_ref = plots._call(table, MIXED)
        assert _receipt(target)[1] == MIXED
    if is_features:
        features._answer(wide_ref, plots.MODERN)
        features._answer(mixed_ref, plots.MODERN[:1])
    else:
        plots._answer(wide_ref, table, plots.MODERN)
        plots._answer(mixed_ref, table, plots.MODERN[:1])

    caplog.clear()
    with plots._managed(tmp_path, monkeypatch, table, "race") as target:
        caller = plots._fresh()
        expected_key = caller._table_cache_hash(table, ALL)
        assert expected_key and expected_key == caller._table_cache_hash(table, MIXED)
        incumbent = None

        def checkpoint(attempt):
            nonlocal incumbent
            if attempt[1] == MIXED:
                assert incumbent is None and not target.exists()
                wide = Context().run(_default, table)
                _exact(wide, wide_ref)
                incumbent = _receipt(target)
                assert incumbent[:2] == (expected_key, ALL)

        trace = (features._trace(target, monkeypatch, checkpoint) if is_features
                 else plots._trace(table, target, monkeypatch, checkpoint))
        mixed = plots._call(table, MIXED, caller)
        _exact(mixed, mixed_ref)
        assert incumbent is not None
        after = _receipt(target)
        assert after[0] == incumbent[0]
        assert trace["writes"] == [(expected_key, MIXED, True), (expected_key, ALL, True)]
        assert not trace["make"]
        mode = "no-stage" if repo_mode else "manual"
        assert ("Falling back to manual aggregation" in caplog.text) is not repo_mode

        current = _receipt(target)
        with monkeypatch.context() as local:
            class WouldRebuild(Exception):
                pass
            def refuse(*args, **kwargs):
                raise WouldRebuild()
            local.setattr(country.Wave, "grab_data", refuse)
            local.setattr(country, "to_parquet", refuse)
            try:
                _exact(_default(table), wide_ref)
                warm_descends = False
            except WouldRebuild:
                warm_descends = True
        assert _receipt(target) == current
        print("PLOT_MIXED_RECEIPT " + json.dumps({
            "table": table, "mode": mode, "wide_rows": len(wide_ref), "mixed_rows": len(mixed),
            "exact_callers": True, "before": _sig(incumbent), "after": _sig(after),
            "same_inode": after[2] == incumbent[2], "same_bytes": after[3] == incumbent[3],
            "warm_would_rebuild": warm_descends, "writer_plans": trace["writes"],
            "owned": trace.get("owned", trace.get("descriptors")),
            "make": trace["make"], "leaves": trace["leaf"],
        }, sort_keys=True), flush=True)
        assert after == incumbent and not warm_descends, "late mixed request lost six-visit incumbent"
