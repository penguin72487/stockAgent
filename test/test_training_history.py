from contextlib import ExitStack
from datetime import UTC, datetime, timedelta
import hashlib
import io
import json
import shutil
import subprocess
import tarfile
from zipfile import ZipFile

import numpy as np
import pytest

from scripts.refresh_training_history import Catalog, ColdSource, training_path
from scripts.refresh_training_live import _publish_curves, _remember_experiments
from stockagent.data_sync.packed_snapshots import SnapshotError
from stockagent.live import training_history as history
from stockagent.live import training_live
from stockagent.live.training_experiment import read_experiment
from stockagent.live.training_final_folds import final_fold_version, read_final_fold_results
from stockagent.live.training_monitor import training_experiment_key


def write_json(path, data):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(data), encoding="utf-8")


def make_run(root, name):
    base = root / name
    write_json(base / "run_manifest.json", {
        "dataset_fingerprint": "f" * 64, "selected_fold_ids": [1, 2, 3], "run_mode": "train",
        "execution_mode": "tw_day_trade",
        "data_summary": {"first_date": "2020-01-02", "last_date": "2024-01-03", "dates": 752},
        "configuration": {"secret": "/private/token"},
    })
    write_json(base / "progress.json", {"fold": {"completed_ids": [1, 3]}})
    for fold, years, dates in [(1, [2020], ["2022-01-03", "2023-01-03"]),
                               (2, [2020, 2021], ["2023-01-03", "2024-01-02"]),
                               (3, [2020, 2021, 2022], ["2024-01-02", "2024-01-03"])]:
        folder = base / f"fold_{fold:02d}"
        write_json(folder / "fold_complete.json", {"fold_id": fold, "status": "complete", "train_years": years,
                                                    "test_date_start": dates[0], "test_date_end": dates[-1]})
        write_json(folder / "metrics.json", {"fold_id": fold, "test_metrics": {"cumulative_return": 0.123}})
        (folder / "daily_portfolio_returns.csv").write_text(
            "date,portfolio_return,benchmark_return\n" + "\n".join(f"{date},0.1,0.05" for date in dates), encoding="utf-8")
        curve = base / ("train_" + "-".join(map(str, years))) / "epoch_curve.jsonl"
        curve.parent.mkdir()
        curve.write_text('{"epoch":1,"train_loss":0.2,"val_mean":0.3,"test_mean":0.4, '
                         '"test_mean_scope":"sampled_first_fold_first_test_year","test_mean_fold_id":1}\n'
                         '{"epoch":2,"train_loss":0.1,"val_mean":0.2,"test_mean":null}\n', encoding="utf-8")


def test_same_dataset_keeps_independent_ablation_folds_and_rebuilds_metrics(tmp_path):
    data = tmp_path / "source"
    make_run(data, "study/control")
    make_run(data, "study/ablation")
    output = tmp_path / "output"
    collector = Catalog(output)
    for record in history.build_training_records(history.DirectorySource(data, "本機", "markets")):
        collector.add(record)
    collector.publish()
    catalog = history.read_history_catalog(root=output)
    assert len(catalog["rows"]) == 2
    assert {row["dataset"]["fingerprint"] for row in catalog["rows"]} == {"f" * 64}
    assert {row["name"] for row in catalog["rows"]} == {"control", "ablation"}
    assert {tuple(row["fold_ids"]) for row in catalog["rows"]} == {(1, 3)}
    run = catalog["rows"][0]["id"]
    assert history.read_history_record(output, run)["execution_mode"] == "tw_day_trade"
    assert history.read_history_experiment(run, 2, root=output) is None
    record = history.read_history_experiment(run, 1, root=output)
    view = record["view"]
    assert "locations" not in view and "/private/token" not in json.dumps(record)
    assert view["loss"] == [[1, 2], [0.2, 0.1], [0.3, 0.2], [0.4, None]]
    assert view["test_curve_scopes"] == [{"scope": "sampled_first_fold_first_test_year", "fold": 1}]
    assert view["folds"][0]["scopes"]["first_year"]["log_return"] == pytest.approx([0.1, 0.05])
    assert view["year_review"]["folds"] == [1, 3]
    assert view["year_review"]["log_nav"][0] == ["2022-01-03", "2024-01-02", "2024-01-03"]
    assert view["year_review"]["log_nav"][1][-1] == pytest.approx(0.3 / np.log(10))


def test_local_history_refresh_skips_archive_mount_and_keeps_verified_projection(tmp_path, monkeypatch):
    from scripts import refresh_training_history as refresh
    from stockagent.data_sync import working_set_policy

    root, output = tmp_path / 'repo', tmp_path / 'history'
    data = root / 'artifacts/markets'
    make_run(data, 'study/cold')
    make_run(data, 'study/warm')
    monkeypatch.setattr(refresh, 'ROOT', root)
    monkeypatch.setattr(refresh, 'HOT', tmp_path / 'hot')
    monkeypatch.setattr(refresh, 'remote_records', lambda *_args, **_opts: [])
    monkeypatch.setattr(refresh, 'on_demand_mounts', lambda: set())
    refresh.refresh(output, None, None, None, skip_cold=True)
    archive = data / 'study/cold'
    monkeypatch.setattr(refresh, 'on_demand_mounts', lambda: {archive})
    from types import SimpleNamespace
    scandir = working_set_policy.os.scandir

    def warm_only(path):
        assert not path.is_relative_to(archive)
        return scandir(path)

    monkeypatch.setattr(working_set_policy, 'os', SimpleNamespace(scandir=warm_only))
    refresh.refresh(output, None, None, None, skip_cold=True)
    catalog = history.read_history_catalog(root=output)
    assert {row['name'] for row in catalog['rows']} == {'cold', 'warm'}
    assert catalog['sources']['local']['runs'] == 1
    assert catalog['sources']['local']['on_demand_workspaces_skipped'] == 1


def test_bulk_history_checks_shared_workspace_before_extracting(tmp_path, monkeypatch):
    import hashlib
    from types import SimpleNamespace

    from scripts import refresh_training_history as refresh
    from stockagent.data_sync import bulk_archive

    cold, workspace = tmp_path / 'cold', tmp_path / 'workspace'
    (cold / 'heads/legacy-vast-bulk-markets-example').mkdir(parents=True)
    scratch = workspace / '.training-history'
    scratch.mkdir(parents=True)
    members = b'[]'
    plan = json.dumps({'compressed_sha256': 'fixed', 'parts': [{'path': 'part', 'bytes': 10, 'sha256': 'fixed'}]}).encode()
    manifest = {'metadata': {'member_inventory_sha256': hashlib.sha256(members).hexdigest(),
                             'compressed_parts_sha256': hashlib.sha256(plan).hexdigest(),
                             'compressed_sha256': 'fixed'}}
    entries = [{'path': name, 'kind': 'file', 'size': size, 'sha256': 'fixed'} for name, size in (
        ('member_inventory.json', len(members)), ('compressed_parts.json', len(plan)), ('part', 10))]
    monkeypatch.setattr(refresh.packed, 'resolve_latest_packed',
                        lambda *_args, **_kwargs: SimpleNamespace(manifest=manifest, manifest_sha256='a'*64))
    monkeypatch.setattr(refresh.packed, '_iter_inventory', lambda *_args: iter(entries))
    monkeypatch.setattr(refresh, 'ColdSource', lambda *_args, **_kwargs: SimpleNamespace(
        _packed_bytes=lambda entry, _: {'member_inventory.json': members, 'compressed_parts.json': plan}[entry['path']]))
    monkeypatch.setattr(bulk_archive, 'validate_parts_plan', lambda _: None)
    monkeypatch.setattr(refresh, '_bulk_selection', lambda *_args: (
        {'folder/file': {'size': 10}}, {'folder/file': 'folder/file'}, {}))
    monkeypatch.setattr(refresh.workspace_volume, 'configuration', lambda: {'mount_point': str(workspace)})

    def unavailable(growth, *, key, c):
        assert key.startswith('training-history-bulk-') and growth > 10
        assert c['mount_point'] == str(workspace)
        raise refresh.CapacityDeferred('filesystem_headroom_exhausted')

    monkeypatch.setattr(refresh.workspace_volume, 'reserve_write', unavailable)
    monkeypatch.setattr(refresh, '_read_bulk_tar', lambda *_args: pytest.fail('extracted below floor'))
    catalog = Catalog(tmp_path / 'history')
    refresh.record_bulk(catalog, root=cold)
    assert catalog.stats['bulk']['state'] == 'waiting'
    assert catalog.stats['bulk']['deferred'] == 1
    assert not list(scratch.iterdir())


def test_final_fold_comparison_waits_for_the_planned_fold_and_joins_live_history(tmp_path):
    archive, observed = tmp_path / "history", tmp_path / "observed"
    start, end = "2026-01-02", "2026-09-24"
    stamp = "2026-12-04T00:48:00+00:00"
    logical = "markets/tw_futures_example/0845"
    control = "control-0845"
    run_id, old_id = "h-" + "a" * 32, "h-" + "b" * 32

    def fold(number, total, state="complete"):
        strategy = {"cumulative_return": total, "max_drawdown": -.251, "sharpe": -1.23, "sortino": 3.45, "calmar": 0.}
        benchmark = {"cumulative_return": .619, "max_drawdown": -.179, "sharpe": 2.01}
        return {"fold": number, "summary": {"fold": number, "state": state, "scopes": {
            "full": {"start": start, "end": end, "rows": 178, "strategy": strategy, "tx": benchmark},
            "first_year": {"strategy": {"cumulative_return": .02, "max_drawdown": -.01, "sharpe": 9.}},
        }}}

    rows = [{"id": run_id, "name": "0845", "location": logical, "study": "tw_futures_example", "started_at": stamp,
             "family": "taiwan_index_futures_tx_mtx_tmf"},
            {"id": old_id, "name": "舊實驗", "location": "markets/tw_scratch_trial/replay", "study": "tw_scratch_trial",
             "family": "taiwan_stock_etf", "clock": "observed_session_open"}]
    write_json(archive / "index.json", {"contract": history.CATALOG_CONTRACT, "rows": rows, "observed_at": stamp, "sources": {}})
    write_json(archive / "runs" / f"{run_id}.json", {"id": run_id, "folds": [fold(13, .91)],
                                                   "locations": {"model": "/private/model.pt"}})
    write_json(archive / "runs" / f"{old_id}.json", {"id": old_id, "folds": [fold(10, .41), fold(11, .54)]})
    run = {"name": "完整期間對照", "clock": "08:45", "location": "artifacts/" + logical, "started_at": stamp,
           "folds": [fold(13, .91), fold(14, 0, "pending")], "reports": [{"kind": "history", "folds": [14]}]}
    snapshot = {"contract": "stockagent_training_experiment_v1", "observed_at": stamp, "source_state": "ok", "runs": {control: run}}
    write_json(observed / "index.json", snapshot)

    before = read_final_fold_results(tmp_path, history_root=archive, detail_root=observed)
    version = final_fold_version(archive, observed)
    assert [(point["id"], point["fold"], point["return"]) for point in before["points"]] == [(old_id, 11, .54)]
    assert before["points"][0]["category"] == "tw-day-trade"
    assert before["coverage"]["incomplete"] == 1 and not before["benchmarks"]

    run["folds"][-1] = fold(14, .81)
    write_json(observed / "index.json", snapshot)
    after = read_final_fold_results(tmp_path, history_root=archive, detail_root=observed)
    assert final_fold_version(archive, observed) != version and after["revision"] != before["revision"]
    point = next(point for point in after["points"] if point["planned"])
    assert (point["id"], point["fold"], point["return"], point["mdd"]) == (training_experiment_key(logical, stamp), 14, .81, .251)
    assert point["market"] == "futures" and point["category"] == "tw-index-futures"
    assert [point[key] for key in ("cagr", "sharpe", "sortino", "calmar")] == [None, -1.23, 3.45, 0.]
    assert len(after["points"]) == 2 and after["coverage"]["incomplete"] == 0
    assert after["benchmarks"][0]["return"] == .619 and after["benchmarks"][0]["sharpe"] == 2.01
    assert "/private/model.pt" not in json.dumps(after)


def test_experiment_joins_verified_folds_and_outlives_the_job(tmp_path):
    data, output = tmp_path / "source", tmp_path / "history"
    live_path, detail_root = tmp_path / "live.json", tmp_path / "detail"
    make_run(data, "study/control")
    base = data / "study/control"
    manifest_path = base / "run_manifest.json"
    manifest = json.loads(manifest_path.read_bytes())
    stamp = datetime.now(UTC)
    started = (stamp - timedelta(hours=1)).isoformat()
    identity = training_experiment_key("markets/study/control", started)

    def publish_history(start, folds):
        write_json(manifest_path, {**manifest, "started_at": start})
        write_json(base / "progress.json", {"fold": {"completed_ids": folds}})
        catalog = Catalog(output)
        for record in history.build_training_records(history.DirectorySource(data, "本機", "markets")):
            catalog.add(record)
        catalog.publish()
        return next(row["id"] for row in history.read_history_catalog(root=output)["rows"] if row["started_at"] == start
                    and row["fold_ids"] == folds)

    archived = publish_history(started, [1, 3])
    publish_history((stamp - timedelta(hours=2)).isoformat(), [2])
    revision, job_id = "c" * 64, "b" * 24
    loss = [[1, 2], [0.6, 0.5], [0.7, 0.65], [0.8, None]]
    job = {"id": job_id, "name": "Current experiment", "experiment": identity, "state": "running",
           "fold": {"id": 2, "total": 3}, "epoch": {"current": 2}, "curve_revision": revision,
           "curve_update": {"revision": revision, "loss": loss}}
    nodes = [{"node": "penguin", "source_state": "ok", "observed_at": stamp.isoformat(), "jobs": [job]}]
    _publish_curves(live_path, nodes)
    _remember_experiments(live_path, nodes)
    write_json(live_path, {"contract": training_live.CONTRACT, "nodes": nodes})

    kwargs = {"history_root": output, "detail_root": detail_root, "live_path": live_path}
    live_result = read_experiment(node="penguin", job_id=job_id, **kwargs)
    history_result = read_experiment(archived, 2, **kwargs)
    assert live_result == history_result and live_result["run"] == identity
    view = live_result["view"]
    assert [(row["fold"], row["state"]) for row in view["folds"]] == [(1, "complete"), (2, "running"), (3, "complete")]
    assert view["loss"] == loss and not view.get("nav") and view["completed_folds"] == 2
    finished = read_experiment(identity, 1, include_locations=True, **kwargs)["view"]
    assert finished["backtest_run"] == archived and finished["nav"] and finished["locations"]["fold"]["metrics"]
    assert "locations" not in read_experiment(identity, 1, **kwargs)["view"]

    nodes[0]["jobs"] = []
    write_json(live_path, {"contract": training_live.CONTRACT, "nodes": nodes})
    training_live.curve_file(live_path, "penguin", job_id, revision).unlink()
    ended = read_experiment(node="penguin", job_id=job_id, fold=2, **kwargs)
    assert ended["run"] == identity and ended["view"]["folds"][1]["state"] == "incomplete"
    assert ended["view"]["loss"] == loss
    full_archive = publish_history(started, [1, 2, 3])
    finished = read_experiment(node="penguin", job_id=job_id, fold=2, **kwargs)
    assert finished["run"] == identity and finished["view"]["completed_folds"] == 3
    assert finished["view"]["backtest_run"] == full_archive and finished["view"]["nav"]


def test_training_original_path_resolution():
    assert training_path("/root/stockAgent/artifacts/markets/study/run") == "markets/study/run"
    assert training_path("ablations/study") == "ablations/study"
    assert training_path("cache/markets/unrelated") is None
    assert training_path("markets/../secret") is None


def test_large_legacy_record_migrates_and_reads_only_selected_fold(tmp_path, monkeypatch):
    monkeypatch.setattr(history, "MAX_CHART_POINTS", 32)
    root = tmp_path / "output"
    run = "h-" + "a" * 32
    dates = [str(day) for day in range(200)]
    lhs, rhs = [0] * len(dates), [0] * len(dates)
    lhs[51], rhs[147] = -8, 7
    series = [dates, lhs, rhs]
    window = {"first_year": {"rows": 119}, "full": {"rows": len(dates)}}
    records = [{"fold": fold, "summary": {"fold": fold, "scopes": window}, "locations": {}, "identity": [],
                "nav": series, "log_nav": series, "loss": [[1], [fold], [fold], [fold]]} for fold in (1, 2)]
    path = root / "runs" / (run + ".json")
    write_json(path, {"id": run, "benchmark": "benchmark", "name": "study", "logical": "markets/study", "source": "test",
                      "fingerprint": "fingerprint", "dataset": {}, "folds": records,
                      "year_review": {"log_nav": series, "folds": [1, 2]}})
    assert history.migrate_history_projections(root) == 1
    assert history.migrate_history_projections(root) == 0
    history._fold_path(root, run, 1).unlink()
    view = history.read_history_experiment(run, 2, root=root)["view"]
    assert view["loss"] == [[1], [2], [2], [2]]
    assert len(view["log_nav"][0]) <= 32
    assert view["log_nav"][0][view["plot_rows"]["first_year"] - 1] == "118"
    assert view["log_nav"][0][-1] == "199"
    assert min(view["log_nav"][1]) == -8
    assert max(view["log_nav"][2]) == 7
    assert view["year_review"]["rows"] == view["folds"][1]["scopes"]["full"]["rows"] == 200


def test_cold_projection_checks_exact_selected_member(tmp_path, monkeypatch):
    from scripts import refresh_training_history as collector

    path = tmp_path / "pack.zip"
    original = b'{"fold_id":1}'
    with ZipFile(path, "w") as archive:
        archive.writestr("fold_01/metrics.json", original)
        archive.writestr("fold_01/model.pt", b"unused")
    member = {"path": "fold_02/metrics.json", "size": len(original), "sha256": hashlib.sha256(original).hexdigest(),
              "storage": {"kind": "pack", "object_sha256": "object", "member": "fold_01/metrics.json"}}
    with ExitStack() as stack:
        source = object.__new__(ColdSource)
        source.root = tmp_path
        source.objects = {"object": {"kind": "pack", "relpath": "pack.zip", "bytes": path.stat().st_size}}
        source.native = False
        source.packs = {}
        source.exits = stack
        monkeypatch.setattr(collector.packed, "_read_object_path", lambda root, name: root / name)
        assert source._packed_bytes(member, 100) == original
        with pytest.raises(SnapshotError, match="checksum"):
            source._packed_bytes({**member, "sha256": "f" * 64}, 100)


@pytest.mark.skipif(not shutil.which("zstd"), reason="zstd runtime not installed")
def test_bulk_projection_selects_and_verifies_unique_folds_without_weights(tmp_path):
    from scripts.refresh_training_history import _bulk_selection, _read_bulk_tar

    root = "ablations/study/control"
    bodies = {f"{root}/run_manifest.json": b'{"selection":"original"}',
              f"{root}/fold_01/fold_complete.json": b'{"status":"complete","fold_id":1}',
              f"{root}/fold_01/metrics.json": b'{"fold_id":1}',
              f"{root}/fold_01/daily_portfolio_returns.csv": b'date,portfolio_return,benchmark_return\n2020-01-01,0,0\n',
              f"{root}/fold_01/test_backtest.npz": b"unneeded full array",
              f"{root}/fold_01/model.pt": b"unneeded weights"}
    entries = {name: {"path": name, "kind": "file", "size": len(value), "sha256": hashlib.sha256(value).hexdigest()}
               for name, value in bodies.items()}
    pending, aliases, records = _bulk_selection({"rows": list(entries.values())}, {})
    assert f"{root}/fold_01/model.pt" not in pending and f"{root}/fold_01/model.pt" in records
    assert f"{root}/fold_01/test_backtest.npz" not in aliases and len(pending) == 4
    assert not _bulk_selection({"rows": list(entries.values())}, {(root, 1): [(
        entries[f"{root}/run_manifest.json"]["sha256"],
        {entries[f"{root}/fold_01/fold_complete.json"]["sha256"], entries[f"{root}/fold_01/metrics.json"]["sha256"]},
    )]})[0]
    stream = io.BytesIO()
    with tarfile.open(fileobj=stream, mode="w") as archive:
        for name, content in bodies.items():
            member = tarfile.TarInfo(name)
            member.size = len(content)
            archive.addfile(member, io.BytesIO(content))
    data = subprocess.run(["zstd", "-q", "-c"], input=stream.getvalue(), capture_output=True, check=True).stdout

    class Carrier:
        def member_blocks(self, _):
            yield data

    _read_bulk_tar(Carrier(), [None], pending, tmp_path)
    assert not pending
    for name in aliases:
        assert (tmp_path / name).read_bytes() == bodies[name]
    assert not (tmp_path / root / "fold_01/model.pt").exists()
