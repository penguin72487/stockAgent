from pathlib import Path

import pytest

from stockagent.live import service_code_release as release


@pytest.mark.parametrize("line", [b"STOCKAGENT_DEPLOYMENT_WARMUP_UNTIL=old\n",
    b"export STOCKAGENT_DEPLOYMENT_WARMUP_UNTIL=new\n",
    b"  STOCKAGENT_DEPLOYMENT_WARMUP_UNTIL =bounded\n"])
def test_only_explicit_warm_key_is_ignored(line):
    before = b"TOKEN=private\n# comment\nOTHER=unchanged\n"
    assert release._env_without_deployment_warm_window(line + before) == before
    assert release._env_without_deployment_warm_window(before) == before
    assert release._env_without_deployment_warm_window(before.replace(b"private",b"different")) != before
    similar = b"OTHER_STOCKAGENT_DEPLOYMENT_WARMUP_UNTIL=kept\n"
    assert release._env_without_deployment_warm_window(similar) == similar


def test_duplicate_warm_key_is_rejected():
    with pytest.raises(ValueError,match="duplicate"):
        release._env_without_deployment_warm_window(b"STOCKAGENT_DEPLOYMENT_WARMUP_UNTIL=a\n"
            b"export STOCKAGENT_DEPLOYMENT_WARMUP_UNTIL=b\n")


@pytest.mark.parametrize("role,pid,sha", [("public",2,"a"*64), ("discord",1,"a"*64),
    ("engine",True,"a"*64), ("engine",2,"not-a-sha")])
def test_env_rebind_rejects_unknown_scope_before_any_process_or_mount(monkeypatch,role,pid,sha):
    def unexpected(*_args,**_kwargs):
        pytest.fail("invalid env rebind scope must perform no native process/mount operation")
    monkeypatch.setattr(release,"native_owner_pid",unexpected)
    monkeypatch.setattr(release.subprocess,"run",unexpected)
    with pytest.raises(ValueError):
        release.rebind_deployment_warm_env_view(Path.cwd(),role=role,
            expected_python_pid=pid,expected_manager_sha256=sha)


def test_deleted_env_bind_replacement_is_readonly_and_preparation_failure_is_safe(tmp_path):
    import os
    import subprocess
    import sys
    if os.geteuid() != 0:
        pytest.skip("isolated mount acceptance requires CAP_SYS_ADMIN")
    fixture = r'''
from pathlib import Path
import json, os, subprocess, sys
from stockagent.live.service_code_release import _prepare_readonly_env_view
root=Path(sys.argv[1]); program=sys.argv[2]
source=root/'source'; target=root/'target'
source.write_bytes(b'SYNTHETIC=original\n');target.touch()
subprocess.run(['mount','--bind','--read-only',str(source),str(target)],check=True)
new=root/'next';new.write_bytes(b'SYNTHETIC=updated\n');os.replace(new,source)
fd=os.open(source,os.O_RDONLY)
try:
    assert target.stat().st_nlink==0
    bad=program.replace('    # PRE_ATTACH_VALIDATION',"    raise RuntimeError('fixture_rejected')")
    tree=_prepare_readonly_env_view(fd)
    s=os.fstat(fd); facts=json.dumps([s.st_dev,s.st_ino,s.st_size,s.st_mtime_ns,s.st_ctime_ns])
    result=subprocess.run([sys.executable,'-B','-c',bad,str(target),str(tree),facts],pass_fds=(tree,),capture_output=True,text=True)
    assert result.returncode==1 and 'fixture_rejected' in result.stderr,result.stderr
    assert target.read_bytes()==b'SYNTHETIC=original\n'
    os.close(tree)
    tree=_prepare_readonly_env_view(fd)
    result=subprocess.run([sys.executable,'-B','-c',program,str(target),str(tree),facts],pass_fds=(tree,),capture_output=True,text=True)
    assert result.returncode==0,result.stderr
    assert target.read_bytes()==b'SYNTHETIC=updated\n'
    assert target.stat().st_ino==source.stat().st_ino
    assert os.statvfs(target).f_flag & os.ST_RDONLY
    os.close(tree)
finally:
    os.close(fd)
'''
    result=subprocess.run(['unshare','--mount','--fork','--',sys.executable,'-B','-c',fixture,
        str(tmp_path),release._DEPLOYMENT_ENV_VIEW_REPLACE],capture_output=True,text=True,timeout=20)
    assert result.returncode==0,result.stderr
