import pytest

from stockagent.live.source_event_mounts import bindings,MountGuard


BASE='1 0 8:1 / / rw shared:1 - ext4 /dev/sda rw\n2 1 8:2 /lake /root/data rw - ext4 /dev/sdb rw\n'


def test_unrelated_mounts_and_propagation_changes_do_not_invalidate_sources(monkeypatch):
    import stockagent.live.source_event_mounts as module
    current=[BASE];monkeypatch.setattr(module,'read_mounts',lambda:current[0])
    guard=MountGuard();roots=['/root/data/datasets']
    current[0]=BASE.replace('shared:1','shared:99')+'30 1 0:45 / /run/temporary rw - tmpfs tmpfs rw\n'
    guard.check(lambda:roots)
    current[0]+='31 1 0:46 / /root/another-project rw - tmpfs tmpfs rw\n'
    guard.check(lambda:roots)
    current[0]+='32 2 8:3 /other /root/data/datasets/sub rw - ext4 /dev/sdc rw\n'
    with pytest.raises(ValueError,match='affected-root'):guard.check(lambda:roots)


def test_external_member_directory_and_source_root_rebinding_are_covered():
    scopes=['/root/data/datasets','/srv/member-parts']
    assert bindings(BASE,scopes)!=bindings(BASE+'3 1 8:3 /parts /srv/member-parts rw - ext4 /dev/sdc rw\n',scopes)
    assert bindings(BASE,scopes)!=bindings(BASE.replace('/lake /root/data','/other /root/data'),scopes)
