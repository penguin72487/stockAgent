"""Small Linux capsule for a reviewed program and data-only mutations."""

from pathlib import Path
import json
import os
import resource
import subprocess
import sys
import tempfile
import time


def invoke(request, budget):
    def limits():
        for name, n in (
            (resource.RLIMIT_CORE, 0),
            (resource.RLIMIT_CPU, budget["child_cpu_s"]),
            (resource.RLIMIT_AS, budget["child_memory_mib"] << 20),
            (resource.RLIMIT_FSIZE, budget["child_output_mib"] << 20),
            (resource.RLIMIT_NOFILE, 96),
        ):
            resource.setrlimit(name, (n, n))

    started = time.perf_counter()
    cpu0 = os.times()
    payload = json.dumps(request, separators=(",", ":"), allow_nan=False).encode()
    if len(payload) > budget["child_input_mib"] << 20:
        raise ValueError("input size limit")
    if os.geteuid() != 0:
        raise RuntimeError(
            "requires a trusted container launcher for the empty-root capsule"
        )
    with tempfile.TemporaryFile() as out, tempfile.TemporaryDirectory() as empty:
        loader = Path(__file__).with_name("capsule.py")
        p = subprocess.run(
            [sys.executable, "-I", "-B", str(loader), empty],
            input=payload,
            stdout=out,
            stderr=subprocess.PIPE,
            close_fds=True,
            timeout=budget["child_wall_s"],
            env={"OPENBLAS_NUM_THREADS": "1", "OMP_NUM_THREADS": "1"},
            preexec_fn=limits,
        )
        if p.returncode:
            raise RuntimeError(
                f"isolated worker exited {p.returncode}: "
                + p.stderr.decode(errors="replace")[-540:]
            )
        out.seek(0)
        raw = out.read((budget["child_output_mib"] << 20) + 1)
        if len(raw) > budget["child_output_mib"] << 20:
            raise ValueError("oversize response")
    result = json.loads(raw)
    proof = result.pop("isolation")
    if (
        proof["uid"] != 65534
        or proof["writable"]
        or proof["cwd"] != "/"
        or proof["root"]
        or proof["gid"] != 65534
        or not proof["no_new_privileges"]
        or proof["network"]
        or proof["filesystem"]
        or set(proof["env"])
        - {"LANG", "LC_CTYPE", "PWD", "OPENBLAS_NUM_THREADS", "OMP_NUM_THREADS"}
    ):
        raise RuntimeError(f"unverified capsule: {proof}")
    cpu = os.times()
    return result, dict(
        wall=time.perf_counter() - started,
        input_bytes=len(payload),
        output_bytes=len(raw),
        child_cpu=cpu.children_user
        + cpu.children_system
        - cpu0.children_user
        - cpu0.children_system,
        isolation=proof,
    )
