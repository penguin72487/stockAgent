import json
import pytest
import torch

from stockagent.training.final_report_recovery import run_with_final_report_recovery,verify_final_report_recovery


DIGEST = "b"*64
MESSAGE = "Distributed phase 'final_fold_artifacts' failed on rank 0: FailOnRecompileLimitHit: Hard failure due to fullgraph=True"
COMMAND = ["train.py","--epochs","1000","--no-resume"]


def write(path, data):
    path.write_text(json.dumps(data))


def stopped(root, *, stale=100, message=MESSAGE):
    group=root/"train_2011-2012"; group.mkdir(exist_ok=True)
    fold=root/"fold_14"; fold.mkdir(exist_ok=True)
    torch.save(dict(epoch=2,model_state_dict={"w":torch.arange(3)},optimizer_state_dict={"step":torch.tensor(2)},
                    rng_state=torch.get_rng_state(),experiment_manifest={"data":"original"},
                    early_stop_patience=100,no_improve_epochs=stale),group/"checkpoint_last.pt")
    (fold/"checkpoint_best.pt").write_bytes(b"original-best")
    (group/"epoch_curve.jsonl").write_text('{"epoch":1,"no_improve":99}\n'+json.dumps(dict(epoch=2,no_improve=stale))+'\n')
    write(root/"run_manifest.json",{"configuration_fingerprint":"original"})
    write(root/"progress.json",dict(state="failed",epoch={"current":2},group={"name":group.name},
        fold={"id":14,"selected_ids":[14],"completed_ids":[]},failure={"type":"RuntimeError","message":message}))


def completed(root):
    write(root/"progress.json",{"state":"complete","fold":{"completed_ids":[14]}})
    write(root/"fold_14/fold_complete.json",{"fold_id":14,"status":"complete"})


def run(root, launch):
    return run_with_final_report_recovery(COMMAND,root=root,fold_id=14,epoch_cap=1000,release_digest=DIGEST,launch=launch)


def test_after_failure_only_report_is_resumed_and_restart_verifies_without_launch(tmp_path):
    seen=[]
    def train(cmd):
        seen.append(cmd[-1])
        if len(seen)==1:
            stopped(tmp_path)
            return 1
        completed(tmp_path)
        return 0
    assert run(tmp_path,train)==0 and seen==["--no-resume","--resume"]
    assert run(tmp_path,train)==0 and len(seen)==2
    proof=verify_final_report_recovery(tmp_path,DIGEST)
    assert proof["terminal_state_equal"] and proof["original"]["epoch"]==2 and proof["state"]=="verified"


def test_resume_rejects_changed_weights_optimizer_or_curve(tmp_path):
    stopped(tmp_path)
    def train(cmd):
        assert cmd[-1]=="--resume"
        state=torch.load(tmp_path/"train_2011-2012/checkpoint_last.pt",weights_only=True)
        state["optimizer_state_dict"]["step"]+=1
        torch.save(state,tmp_path/"train_2011-2012/checkpoint_last.pt")
        completed(tmp_path)
        return 0
    with pytest.raises(ValueError,match="changed the terminal training state"):
        run(tmp_path,train)


def test_unrelated_financial_failure_is_never_treated_as_guard_recovery(tmp_path):
    calls=[]
    def train(cmd):
        calls.append(cmd[-1]); stopped(tmp_path,message="Distributed phase 'final_fold_artifacts' failed on rank 0: ValueError: settlement price missing")
        return 6
    assert run(tmp_path,train)==6 and calls==["--no-resume"]
    assert not (tmp_path/"report_recovery").exists()


def test_nonterminal_checkpoint_cannot_become_a_report_only_retry(tmp_path):
    stopped(tmp_path,stale=12)
    with pytest.raises(ValueError,match="optimizer work"):
        run(tmp_path,lambda cmd:pytest.fail("unexpected optimizer restart"))


def test_persistent_report_failure_retried_only_once(tmp_path):
    stopped(tmp_path)
    assert run(tmp_path,lambda cmd:19)==19
    with pytest.raises(RuntimeError,match="requires review"):
        run(tmp_path,lambda cmd:pytest.fail("repeat of failed recovery"))
