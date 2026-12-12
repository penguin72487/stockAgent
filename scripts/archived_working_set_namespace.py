#!/usr/bin/env python3
"""Attach a pinned E working set using the canonical detached-mount transport."""
from __future__ import annotations

import ctypes
import hashlib
import json
import os
from pathlib import Path
import re
import stat
import sys

from scripts import provider_workspace_namespace as common
from stockagent.data_sync.transport_namespace_handoff import MountAttributes, attach_tree, mount_api
from stockagent.data_sync import working_set_policy as policy


def attach(request):
    source = Path(request['source'])
    dataset = request['dataset']
    probe = (dataset == 'namespace-probe' and source.parent == policy.CONTROL
             and re.fullmatch(r'native-namespace-probe-[0-9a-f]{32}', source.name) is not None)
    if not probe and not policy.allowed_source(dataset,source):
        raise RuntimeError('working-set namespace target is not reviewed')
    observed_namespace = os.stat('self/ns/mnt', dir_fd=request['proc_fd']).st_ino
    if observed_namespace != request['namespace_inode']:
        raise RuntimeError('working-set namespace identity changed')
    tree = request['tree_fd'];info = os.fstat(tree)
    if not stat.S_ISDIR(info.st_mode) or [info.st_dev,info.st_ino] != request['destination_identity']:
        raise RuntimeError('working-set detached E tree identity differs')
    if source.resolve(strict=True) != source:
        raise RuntimeError('working-set namespace target is redirected')
    actual = common.identity(source)
    if actual == request['destination_identity']:
        return {'verified':True,'namespace_inode':observed_namespace,'already_E':True}
    if actual != request['original_identity']:
        raise RuntimeError('working-set namespace contains another C generation')
    automount=request.get('allowed_automount_device')
    automount_restrictions=None
    if automount is not None:
        with open('self/mountinfo',opener=lambda path,flags:os.open(path,flags,dir_fd=request['proc_fd'])) as stream:
            mountinfo=stream.read()
            observed=policy.automount_device(source,mountinfo)
        if actual[0]!=automount or observed!=automount:
            raise RuntimeError('working-set inherited automount is not the original host mount')
        automount_restrictions=policy.automount_flags(source,mountinfo,automount) & 0xF
    if common.mount_state(source, proc_fd=request['proc_fd'])[1]:
        raise RuntimeError('working-set original namespace contains a nested mount')
    restrictions = (automount_restrictions if automount_restrictions is not None
                    else os.statvfs(source).f_flag & 0xF)
    attrs = MountAttributes(restrictions, 0, 0, 0)
    recursive=bool(request.get('children'))
    if recursive and source!=policy.SCOPES['offline-workset-minute-parity']:
        raise RuntimeError('recursive reader is outside the enrolled minute cache')
    mount_api('mount_setattr', (tree,b'',0x1000|(0x8000 if recursive else 0),ctypes.byref(attrs),ctypes.sizeof(attrs)),
              (ctypes.c_int,ctypes.c_char_p,ctypes.c_uint,ctypes.POINTER(MountAttributes),ctypes.c_size_t))
    attach_tree(tree,source)
    if common.identity(source) != request['destination_identity'] or os.statvfs(source).f_flag & 0xF != restrictions:
        raise RuntimeError('working-set namespace readback or mount restrictions differ')
    for name,expected in request.get('children',{}).items():
        if Path(name).name!=name or name in {'.','..'} or common.identity(source/name)!=expected:
            raise RuntimeError('minute reader recursive child identity differs')
    return {'verified':True,'namespace_inode':observed_namespace,'readonly':bool(restrictions & os.ST_RDONLY)}


def main():
    raw=sys.stdin.buffer.read(32769)
    if len(raw)>32768:
        raise RuntimeError('working-set namespace request exceeds bound')
    request=json.loads(raw)
    common.enter(request)
    print(json.dumps(attach(request)))


if __name__=='__main__':
    main()
