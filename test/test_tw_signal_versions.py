"""Published Taiwanese equity versions are not fills or inferred tensor captures."""
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime
from pathlib import Path

import pytest

from stockagent.live import tw_signal_versions as versions
from stockagent.live.score_attribution_store import attribution_root, read_object, write_private_json


MODE = "tw_day_trade_version_fixture"
DAY = "2026-11-25"


def enrollment(repo):
    market = repo / "artifacts/live_signals" / MODE
    config = repo/"services/discord_bot/markets"/(MODE+".yaml")
    config.parent.mkdir(parents=True)
    config.write_text(f"market: {MODE}\nmarket_type: tw\nenabled: true\nday_trade_simulation_enabled: true\n"
                      f"live_output_dir: {market}\n")
    return market


def opening(repo, base, signal, revision, *, asof=DAY):
    from stockagent.live.signal_engine import _publish_signal_pointer
    folder = base / asof / signal
    folder.mkdir(parents=True)
    stamp = DAY + "T09:00:01+08:00"
    summary = {"market":MODE,"signal_id":signal,"asof_date":asof,"execution_mode":"tw_day_trade",
        "execution_preview_only":True,"day_trade_model_observation":"session_open",
        "signal_price_contract":{"opening_execution_eligible":True,"model_observation":"session_open"},
        "live_session_open_feature_applied":True,"price_source":"official",
        "opening_signal_revision":{"index":revision}, "artifact_published_at":stamp}
    artifact = folder / "summary.json"
    write_private_json(artifact, summary)
    write_private_json(folder/"execution_weights.json", {"schema_version":1,"market":MODE,"signal_id":signal,"rows":[]})
    pointer = {"market":MODE, "signal_id":signal, "summary_path":str(artifact),
               "artifact_published_at":stamp,"execution_weights_path":str(folder/"execution_weights.json")}
    assert _publish_signal_pointer(base, summary, pointer).name == "latest_signal.json"
    summary["execution_pointer_written_at"] = pointer["publication_clock_at"]
    return pointer, summary, artifact


def closing(repo, base, day, signal, published, *, asof=None):
    from stockagent.live.tw_day_trade_daily_references import publish_reference, ReferenceGeneration
    asof = asof or day
    folder = base / "daily_references/rolling_close" / asof / signal
    folder.mkdir(parents=True)
    artifact = folder / "summary.json"
    time = day + "T" + published + "+08:00"
    summary = {"market":MODE,"signal_id":signal,"asof_date":asof,"signal_started_at":time,"signal_ready_at":time,
        "artifact_published_at":time,"price_data_date":day,"execution_mode":"tw_day_trade",
        "execution_preview_only":True,"day_trade_model_observation":"session_open","price_source":"panel_close",
        "signal_price_contract":{"opening_execution_eligible":False}}
    write_private_json(artifact, summary)
    write_private_json(folder/"execution_weights.json", {"schema_version":1,"market":MODE,"signal_id":signal,"rows":[]})
    committed = []
    def accept(pointer):
        assert versions.index_committed_signal(repo, summary, artifact, "close", pointer)
        committed.append(versions.publication_receipt(summary, artifact, "close", pointer))
    gen = ReferenceGeneration("close",day,day,("a" if signal=="older" else "b")*64,day+"T13:30:00+08:00")
    assert publish_reference(base,market=MODE,generation=gen,summary_path=artifact,
                             observed_at=datetime.fromisoformat(time), after_commit=accept)
    assert len(committed) == 1
    return committed[0]


def test_every_committed_opening_without_fills_or_capture(tmp_path, monkeypatch):
    monkeypatch.setenv("STOCKAGENT_TW_SCORE_CAPTURE","0")
    base, vault = enrollment(tmp_path), attribution_root(tmp_path)
    first, summary, p = opening(tmp_path,base,"one",0)
    assert versions.index_committed_signal(tmp_path,summary,p,"opening",first)
    second, summary, p = opening(tmp_path,base,"two",1)
    assert versions.index_committed_signal(tmp_path,summary,p,"opening",second)
    assert not (vault/"revisions").exists()
    assert sorted(r["revision"] for r in versions.version_rows(vault,MODE,DAY,"opening")) == [0,1]
    row = first["publication_version"]
    assert versions.read_version(vault,MODE,DAY,"opening",row["key"]) == row
    assert first["publication_clock_at"] == row["published_at"]
    with ThreadPoolExecutor(4) as workers:
        assert all(workers.map(lambda _: versions.commit_publication(vault,row),range(4)))
    with pytest.raises(ValueError,match="collision"):
        versions.commit_publication(vault,{**row,"revision":777})
    with pytest.raises(ValueError):
        versions.commit_publication(vault,{**row,"market":"taifex","day":DAY})
    # A private simulation can create a same-looking artifact, not an official version.
    sim, summary, p = opening(tmp_path,tmp_path/"not_the_enrolled_producer","private",9)
    assert not versions.index_committed_signal(tmp_path,summary,p,"opening",sim)
    assert len(list(versions.version_rows(vault,MODE,DAY,"opening"))) == 2


def test_previously_visible_opening_recovers_even_if_same_directory_link_fails(tmp_path,monkeypatch):
    base, vault = enrollment(tmp_path), attribution_root(tmp_path)
    def unavailable(*_):
        raise OSError("synthetic unavailable hardlink")
    monkeypatch.setattr(versions,"link_published_opening",unavailable)
    head, _, _ = opening(tmp_path,base,"survived",0)
    observed = read_object(base/"latest_signal.json",8192)
    assert observed == head
    assert not (vault/"publication_versions").exists()
    assert list(versions.version_rows(vault,MODE,DAY,"opening")) == [head["publication_version"]]
    assert versions.read_version(vault,MODE,DAY,"opening",head["publication_version"]["key"]) == head["publication_version"]
    versions.recover_committed_opening(tmp_path,base,observed)
    assert versions.read_version(vault,MODE,DAY,"opening",head["publication_version"]["key"]) == head["publication_version"]


def test_native_inode_retains_all_publications_without_an_extra_writer_or_file_sync(tmp_path):
    base, vault = enrollment(tmp_path), attribution_root(tmp_path)
    pointer, _, source = opening(tmp_path,base,"first",4)
    first = pointer["publication_version"]
    node = versions._spool_path(base,DAY,first["key"])
    assert node.samefile(base/"latest_signal.json")
    nxt, _, _ = opening(tmp_path,base,"next",5)
    assert not node.samefile(base/"latest_signal.json")
    assert not (vault/"publication_versions").exists()
    assert versions.read_version(vault,MODE,DAY,"opening",first["key"]) == first
    assert {r["revision"] for r in versions.version_rows(vault,MODE,DAY,"opening")} == {4,5}
    assert versions.archive_opening_links(vault,MODE) == 1
    assert not node.exists() and source.is_file()
    archived=versions.version_path(vault,MODE,DAY,"opening",first["key"])
    assert read_object(archived,65536) == pointer
    assert versions.read_version(vault,MODE,DAY,"opening",first["key"]) == first
    second=versions._spool_path(base,DAY,nxt["publication_version"]["key"])
    assert second.samefile(base/"latest_signal.json") and versions.archive_opening_links(vault,MODE)==0
    assert {r["revision"] for r in versions.version_rows(vault,MODE,DAY,"opening")} == {4,5}


def test_version_link_uses_only_normal_file_and_directory_fsync(tmp_path,monkeypatch):
    import os, stat
    from stockagent.live.signal_engine import _atomic_publish_json
    base = enrollment(tmp_path)
    sample,_,_=opening(tmp_path,base,"measured",0)
    before = tmp_path/"isolated"; before.mkdir()
    measured=[]
    fsync=os.fsync
    def observe(fd):
        measured.append("directory" if stat.S_ISDIR(os.fstat(fd).st_mode) else "file")
        fsync(fd)
    monkeypatch.setattr(os,"fsync",observe)
    timing={}
    _atomic_publish_json(before/"latest_signal.json",sample,allow_nan=False,timings=timing)
    assert measured==["file","directory"] and timing["opening_version_retained"] is True


def test_native_full_asof_component_is_distinct_from_public_session_and_bound_exactly(tmp_path):
    base,vault=enrollment(tmp_path),attribution_root(tmp_path)
    asof=DAY+"T09:56:00.435417+08:00"
    first,summary,path=opening(tmp_path,base,"live-full",4,asof=asof)
    row=first["publication_version"]
    assert (row["day"],row["session"],row["artifact_asof"])==(DAY,DAY,asof)
    assert versions.read_version(vault,MODE,DAY,"opening",row["key"])==row
    opening(tmp_path,base,"newer-full",5,asof=DAY+"T09:57:00.785001+08:00")
    assert versions.archive_opening_links(vault,MODE)==1
    assert versions.read_version(vault,MODE,DAY,"opening",row["key"])==row
    with pytest.raises(ValueError,match="native summary as-of"):
        versions.publication_receipt({**summary,"asof_date":DAY+"T09:56:00.435419+08:00"},path,"opening",first)
    close=closing(tmp_path,base,DAY,"close-full","15:00:00",asof=DAY+"T00:00:00+08:00")
    assert versions.read_version(vault,MODE,DAY,"close",close["key"])==close


def test_switching_model_selector_does_not_accept_the_old_runtime_root(tmp_path):
    base = enrollment(tmp_path)
    cfg = tmp_path/"services/discord_bot/markets"/(MODE+".yaml")
    cfg.write_text(cfg.read_text()+"model_selection_path: selected.yaml\n")
    selected = cfg.parent/"selected.yaml"
    def setup(name):
        selected.write_text(f"mode: manual\nmodel_scoped_live_output: true\noutput_dir: artifacts/{name}\nfold_id: 1\n")
        folder = base/name/"fold_01"
        folder.mkdir(parents=True,exist_ok=True)
        return folder
    old = setup("old")
    ptr, summary, p = opening(tmp_path,old,"v1",0)
    assert versions.index_committed_signal(tmp_path,summary,p,"opening",ptr)
    new = setup("new")
    ptr, summary, p = opening(tmp_path,old,"v2",1)
    assert not versions.index_committed_signal(tmp_path,summary,p,"opening",ptr)
    ptr, summary, p = opening(tmp_path,new,"v3",0)
    assert versions.index_committed_signal(tmp_path,summary,p,"opening",ptr)


def test_latest_only_close_cannot_retire_in_use_legacy_opening_or_unknown_files(tmp_path):
    base, vault = enrollment(tmp_path), attribution_root(tmp_path)
    older = closing(tmp_path,base,DAY,"older","15:00:00")
    olddir = Path(older["summary_path"]).parent
    old = base/"daily_references/close"/DAY/"older"/"legacy.json"
    write_private_json(old,{"keep":True})
    trading = base/DAY/"opening"/"summary.json"
    write_private_json(trading,{"keep":True})
    taifex = tmp_path/"taifex/night.json"
    write_private_json(taifex,{"keep":True})
    assert list(versions.version_rows(vault,MODE,DAY,"close")) == [older]
    with versions.close_input_use(vault,MODE,DAY,older["key"]) as live:
        assert live
        newer = closing(tmp_path,base,DAY,"newer","15:02:00")
        assert versions.retire_superseded_closes(vault,MODE) == 0
    assert list(versions.version_rows(vault,MODE,DAY,"close")) == [newer]
    with pytest.raises(FileNotFoundError):
        versions.read_version(vault,MODE,DAY,"close",older["key"])
    unknown = olddir/"never-delete-an-unknown-source"
    unknown.write_bytes(b"sentinel")
    with pytest.raises(ValueError,match="unproven"):
        versions.retire_superseded_closes(vault,MODE)
    assert unknown.is_file()
    unknown.rename(tmp_path/"sentinel")
    assert versions.retire_superseded_closes(vault,MODE) == 1
    assert not olddir.exists() and Path(newer["summary_path"]).is_file()
    assert all(x.is_file() for x in (old,trading,taifex))


def test_rolling_close_original_isolated_and_late_capture_cannot_resurrect_retired_version(tmp_path,monkeypatch):
    from dataclasses import dataclass
    from queue import Queue
    import numpy as np
    import torch
    from stockagent.live import score_attribution_capture as capture, score_attribution_store as store
    from stockagent.live import score_attribution_worker as worker
    from stockagent.live.signal_engine import _checkpoint_cache_key
    @dataclass
    class Config:
        fixture: bool = True
    base, vault = enrollment(tmp_path), attribution_root(tmp_path)
    older = closing(tmp_path,base,DAY,"older","15:00:00")
    path = Path(older["summary_path"])
    config = tmp_path/"opaque-checkpoint"; config.write_bytes(b"not loaded")
    arr = np.array([[[0.25]]], dtype=np.float32); arr.setflags(write=False)
    queue = Queue(1)
    monkeypatch.setenv("STOCKAGENT_TW_SCORE_CAPTURE","1")
    monkeypatch.setattr(capture,"_QUEUE",queue)
    monkeypatch.setattr(capture,"_start_writer",lambda: None)
    assert capture.schedule_score_capture(repo=tmp_path,artifact_dir=path.parent,summary=read_object(path,65536),
        score_field="score_logits",window=arr,mask=[True],symbols=["2330"],features=["known"],
        dates=[DAY],code=[],config_path=config,config=Config(),checkpoint=config,checkpoint_key=_checkpoint_cache_key(config),
        runtime={},phase="close",reference_commit=older["reference_commit"])
    record = queue.get_nowait()
    try:
        capture.persist_capture(record,admit=lambda *_: {"state":"admitted"})
        source = worker._prove_object(record.directory)
        assert source["retention"] == versions.CLOSE_LATEST
        assert worker.load_window(vault,source,torch.device("cpu")).tolist() == arr.tolist()
        assert [(p,phase) for p,phase,_ in store.captured_revisions(vault)] == [(record.directory,"close")]
        assert not (vault/"input_bases").exists() and not (vault/"reference_commits").exists()
        closing(tmp_path,base,DAY,"newer","15:02:00")
        assert versions.retire_superseded_closes(vault,MODE) == 1
        assert not record.directory.exists()
        capture.persist_capture(record,admit=lambda *_: pytest.fail("stale input resurrected"))
        assert not record.directory.exists()
    finally:
        capture._release_window(record.window)
        queue.task_done()
