"""Trusted Linux loader. No proposal is decoded until isolation probes pass."""

import ctypes
import hashlib
import json
import os
import resource
import socket
import sys
from pathlib import Path

import numpy as np


def enter(empty):
    # Load the reviewed interpreter, libraries and fixed operators before closing the filesystem.
    code = compile(
        Path(__file__).with_name("worker.py").read_bytes(), "worker.py", "exec"
    )
    np.quantile(np.random.default_rng(0).normal(size=12), [0.1, 0.9])
    hashlib.sha256(b"probe").hexdigest()
    lib = ctypes.CDLL("libseccomp.so.2")
    libc = ctypes.CDLL(None)
    lib.seccomp_init.argtypes = [ctypes.c_uint32]
    lib.seccomp_init.restype = ctypes.c_void_p
    lib.seccomp_rule_add.argtypes = [
        ctypes.c_void_p,
        ctypes.c_uint32,
        ctypes.c_int,
        ctypes.c_uint,
    ]
    lib.seccomp_load.argtypes = [ctypes.c_void_p]
    lib.seccomp_syscall_resolve_name.argtypes = [ctypes.c_char_p]
    deny = 0x00050001  # SCMP_ACT_ERRNO(EPERM)
    ctx = lib.seccomp_init(deny)
    if not ctx:
        raise RuntimeError("seccomp init")
    names = (
        "read write close fstat newfstatat brk mmap munmap madvise mprotect mremap "
        "futex clock_gettime getrusage getpid gettid getrandom rt_sigaction rt_sigreturn "
        "rt_sigprocmask exit exit_group lseek sched_yield sigaltstack"
    )
    for name in names.split():
        number = lib.seccomp_syscall_resolve_name(name.encode())
        if number < 0 or lib.seccomp_rule_add(ctx, 0x7FFF0000, number, 0):
            raise RuntimeError("incomplete sandbox")
    os.chroot(empty)
    os.chdir("/")
    root_contents = os.listdir("/")
    os.setgroups([])
    os.setgid(65534)
    os.setuid(65534)
    if libc.prctl(38, 1, 0, 0, 0) != 0:
        raise RuntimeError("no_new_privs")
    proof = dict(
        uid=os.getuid(),
        gid=os.getgid(),
        root=root_contents,
        cwd=os.getcwd(),
        env=sorted(os.environ),
        writable=os.access("/", os.W_OK),
    )
    if lib.seccomp_load(ctx):
        raise RuntimeError("filter unavailable")
    for fn in (lambda: os.open("/", os.O_RDONLY), socket.socket):
        try:
            fn()
        except PermissionError:
            continue
        raise RuntimeError("forbidden capability")
    proof.update(no_new_privileges=True, network=False, filesystem=False)
    exec(code, {"__name__": "__main__", "ISOLATION": proof})


if __name__ == "__main__":
    enter(sys.argv[1])
