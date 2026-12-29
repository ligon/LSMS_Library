"""Generated stock ordinary Tanzania plot writers. No survey-source inputs."""
from contextvars import Context
import hashlib
import json

import pytest

from lsms_library.yaml_utils import load_yaml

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

# The shipped leaf checksums every original member, so generated Stata
# cannot stand in for its inputs. Pin a positive synthetic leaf in the
# temporary country and check the shipped pin separately, as for #2097.
INPUTS = f"""
import pandas as pd
from lsms_library.local_tools import to_parquet

index = pd.MultiIndex.from_tuples(
    [(t, f"fixture-upd-{{k}}", "1", "Urea", "(not crop-specific)", "kg",
      "short rains", "unresolved_observation") for k, t in enumerate({plots.OLD!r}, 1)],
    names=["t", "i", "plot_id", "input", "crop", "u", "season", "input_obs"])
frame = pd.DataFrame(dict(Quantity=[1., 2., 3., 4.], Purchased=True, Quantity_purchased=None,
                          Unit_purchased=None, Improved=None, Value_purchased=85.,
                          Derivation=None, SourceMember="synthetic/3B", season_year=None,
                          VoucherReceipt="unasked", VoucherReceipt1=None, VoucherReceipt2=None),
                     index=index).astype(dict(
                         Quantity="Float64", Purchased="boolean", Quantity_purchased="Float64",
                         Unit_purchased="string", Improved="boolean", Value_purchased="Float64",
                         Derivation="string", SourceMember="string", season_year="Int64",
                         VoucherReceipt="string", VoucherReceipt1="string", VoucherReceipt2="string"))
to_parquet(frame, "plot_inputs.parquet")
"""


LABOR = f"""
import pandas as pd
from lsms_library.local_tools import to_parquet

index = pd.MultiIndex.from_tuples(
    [(t, f"fixture-upd-{{k}}", "1", "family", "short rains")
     for k, t in enumerate({plots.OLD!r}, 1)], names=["t", "i", "plot_id", "source", "season"])
frame = pd.DataFrame(dict(PersonDays=[1., 2., 3., 4.], Wage=None,
                          Derivation="::plot_labor::member-day-sum", SourceMember="synthetic/3B",
                          season_year=[2007, 2009, 2011, 2013]), index=index).astype(dict(
    PersonDays="Float64", Wage="Float64", Derivation="string", SourceMember="string", season_year="Int64"))
to_parquet(frame, "plot_labor.parquet")
"""


def _install_leaf(tz, table):
    path = tz / "2008-15" / "_" / f"{table}.py"
    path.write_text({"plot_inputs": INPUTS, "plot_labor": LABOR}[table])
    scheme = tz / "_" / "data_scheme.yml"
    text = scheme.read_text()
    digest = load_yaml(scheme)["Independent Wave Leaves"][table]["scripts"]["2008-15"]
    assert text.count(digest) == 1
    scheme.write_text(text.replace(digest, hashlib.sha256(path.read_bytes()).hexdigest()))


def _answer_inputs(frame, old, modern):
    t = frame.index.get_level_values("t")
    plots._answer(frame[t.isin(modern)], "plot_inputs", modern)
    assert set(t) == set(old + modern)
    assert len(frame[t.isin(old)]) == len(old)
    for wave in old:
        k = plots.OLD.index(wave) + 1
        row = frame.loc[(f"fixture-upd-{k}", wave, str(100 + k), "1", "Urea",
                         "(not crop-specific)", "Kg", "short rains", "unresolved_observation")]
        assert row.Quantity == k and row.Value_purchased == 85. and row.Purchased
        assert row.SourceMember == "synthetic/3B" and row.VoucherReceipt == "unasked"
        assert row[["Quantity_purchased", "Unit_purchased", "Improved", "Derivation",
                    "season_year", "VoucherReceipt1", "VoucherReceipt2"]].isna().all()


def _answer_labor(frame, old, modern):
    t = frame.index.get_level_values("t")
    plots._answer(frame[t.isin(modern)], "plot_labor", modern)
    assert set(t) == set(old + modern)
    assert len(frame[t.isin(old)]) == len(old)
    for wave in old:
        k = plots.OLD.index(wave) + 1
        row = frame.loc[(f"fixture-upd-{k}", wave, str(100 + k), "1", "family", "short rains")]
        assert row.PersonDays == k and row.isna()["Wage"]
        assert row.SourceMember == "synthetic/3B" and row.season_year == 2005 + 2 * k
        assert row.Derivation == "::plot_labor::member-day-sum"


@pytest.mark.parametrize("table", plots.TABLES)
def test_plot_table_declares_three_owned_leaves(table):
    entry = load_yaml(plots.SOURCE / "_/data_scheme.yml")["Independent Wave Leaves"][table]
    assert "absent_alias_groups" not in entry
    assert entry["make"] == country._wave_leaf_make_digest(plots.SOURCE / "_/Makefile")
    assert entry["scripts"] == {
        folder: hashlib.sha256((plots.SOURCE / folder / "_" / f"{table}.py").read_bytes()).hexdigest()
        for folder in ("2008-15", *plots.MODERN)}


@pytest.mark.parametrize("table, repo_mode", [
    pytest.param("plot_inputs", False, id="inputs-manual"),
    pytest.param("plot_labor", False, id="labor-manual"),
    # plot_features left this group in GH #2097: 2008-15 now produces it.
    # test_gh1831_tanzania_plot_features_publication covers its owned 2008-15 leaf.
    pytest.param("plot_inputs", True, id="inputs-no-stage"),
    pytest.param("plot_labor", True, id="labor-no-stage"),
])
def test_late_mixed_keeps_six_visit_file(table, repo_mode, tmp_path, monkeypatch, request, caplog):
    assert _country_publication.supports_cooperative_publication()
    is_features = table == "plot_features"
    configs, tz = request.getfixturevalue("features_stock" if is_features else "plot_stock")
    _install_leaf(tz, table)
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
    assert [w for w in ALL if table in model[w].data_scheme] == ALL
    assert (tz / "2008-15" / "_" / f"{table}.py").is_file()
    assert not model._resolve_materialize_stages(table, ALL)
    with plots._managed(tmp_path, monkeypatch, table, "independent-wide") as target:
        wide_ref = _default(table)
        assert _receipt(target)[1] == ALL
    with plots._managed(tmp_path, monkeypatch, table, "independent-mixed") as target:
        mixed_ref = plots._call(table, MIXED)
        assert _receipt(target)[1] == MIXED
    if table == "plot_inputs":
        _answer_inputs(wide_ref, plots.OLD, plots.MODERN)
        _answer_inputs(mixed_ref, plots.OLD[:1], plots.MODERN[:1])
    elif is_features:
        features._answer(wide_ref, plots.MODERN)
        features._answer(mixed_ref, plots.MODERN[:1])
    else:
        _answer_labor(wide_ref, plots.OLD, plots.MODERN)
        _answer_labor(mixed_ref, plots.OLD[:1], plots.MODERN[:1])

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


@pytest.mark.parametrize("leaf", [False, True], ids=["without-early-script", "with-early-script"])
@pytest.mark.parametrize("table", plots.TABLES)
def test_the_shared_folder_cannot_claim_the_old_absence(plot_stock, leaf, table):
    _, tz = plot_stock
    if leaf:
        _install_leaf(tz, table)
    model = plots._fresh()
    assert (table in model[ALL[0]].data_scheme) is leaf
    assert model._owned_tanzania_upd_absences(table, ALL) == frozenset()
    assert model._owned_tanzania_upd_absences(table, MIXED) == frozenset()
