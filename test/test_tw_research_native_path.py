from stockagent.live.tw_research_native_path import add_verified


def test_native_path_is_separate_closed_and_complete_or_not_published():
    study={"score":-1.,"reference_score":1.,"methods":{"integrated_gradients":{"status":"residual_exceeds_tolerance"}},
           "method_states":{},"features":["a","b"],"window_dates":["2026-11-25","2026-11-26"]}
    path=dict(status="verified",contract="two_order_native_time_feature_replacement_v1",orders=2,
              feature_effects=[-3.,1.],signed_time_matrix=[[-2.,.75],[-1.,.25]],private="never")
    out=add_verified(study,path)
    assert out["method_states"]["native_path"]=="verified" and "private" not in out["methods"]["native_path"]
    assert out["methods"]["integrated_gradients"]==study["methods"]["integrated_gradients"]
    for bad in (dict(path,orders=1),dict(path,signed_time_matrix=[[-3.,1.]]),
                dict(path,feature_effects=[-3.01,1.01]),dict(path,signed_time_matrix=[[None,None],[-1.,.25]])):
        assert add_verified(study,bad) is study


def test_private_reader_takes_only_existing_read_only_shared_lock(tmp_path,monkeypatch):
    from stockagent.live import tw_research_native_path as reader
    import os,pytest
    p=tmp_path/"close.use.lock";p.touch(mode=0o400)
    original=os.open
    def read_only(path,flags,*args):
        assert not flags & (os.O_WRONLY|os.O_RDWR|os.O_CREAT|os.O_TRUNC)
        return original(path,flags,*args)
    monkeypatch.setattr(reader.os,"open",read_only)
    with reader._read_lease(p):pass
    with pytest.raises(FileNotFoundError):
        with reader._read_lease(tmp_path/"does-not-exist"):pass
