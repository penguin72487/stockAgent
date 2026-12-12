"""Exercise the actual rendered boot script in a checkout-free sandbox."""
from __future__ import annotations

import json
import os
from pathlib import Path
import subprocess
import sys

import pytest

from deploy.vast import render_worker_template as template


def _executable(path: Path, content: str) -> Path:
    path.write_text(content, encoding="utf-8")
    path.chmod(0o700)
    return path


@pytest.fixture
def fake_worker(tmp_path):
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    mock_module = tmp_path / "torch.py"
    mock_module.write_text("""
import os
from types import SimpleNamespace

__version__ = os.environ.get('FAKE_TORCH_VERSION', '2.11.0+cu128')
version = SimpleNamespace(cuda='12.8')
def initialize():
    if os.environ.get('FAKE_CUDA_ERROR') == 'init':
        raise RuntimeError('CUDA initialization failed despite NVML discovery')
def synchronize(index):
    if os.environ.get('FAKE_CUDA_ERROR') == 'sync' and index == 1:
        raise RuntimeError('second device synchronization failed')
cuda = SimpleNamespace(
    is_available=lambda: True, device_count=lambda: int(os.environ.get('FAKE_CUDA_COUNT', '2')),
    init=initialize, get_device_name=lambda index: f'GPU {index}', synchronize=synchronize,
)
ones = lambda n, device: SimpleNamespace(item=lambda: 1.0)
""", encoding="utf-8")
    # Keep the rendered here-document unchanged, including isolated-mode flags.
    # This executable only supplies Torch's test double on an isolated sys.path.
    interpreter = _executable(bin_dir / "image python", f"""#!{sys.executable}
import sys
assert sys.argv[1:4] == ['-I', '-B', '-']
sys.argv = sys.argv[3:]
sys.path.insert(0, {str(tmp_path)!r})
exec(compile(sys.stdin.read(), '<rendered-onstart>', 'exec'))
""")
    _executable(bin_dir / "nvidia-smi", """#!/bin/bash
if [[ ${FAKE_NVML_ERROR:-} == 1 ]]; then
    printf '%s\\n' 'Failed to initialize NVML: Unknown Error' >&2
    exit 1
fi
printf '%s\\n' 'GPU-first, RTX Fixture, 575.64.03, 32607 MiB' 'GPU-second, RTX Fixture, 575.64.03, 32607 MiB'
""")
    workspace = tmp_path / "test workspace"
    log_directory = tmp_path / "probe logs"
    env = {**os.environ, "PATH": f"{bin_dir}:{os.defpath}", "CONTAINER_ID": "12345",
           "GPU_COUNT": "2", "STOCKAGENT_TEST_SECRET": "NEVER_LOG_THIS"}
    profile = {
        **json.loads(template.PROFILE.read_text(encoding="utf-8")),
        "workspace": str(workspace),
        "log_directory": str(log_directory),
        "image_python": str(interpreter),
    }

    def run(*, min_gpus=1, min_free_gib=1, check=True, **env_changes):
        script = template.render_onstart(profile, min_gpus=min_gpus, min_free_gib=min_free_gib)
        result = subprocess.run(
            ["bash", "-s", "--", "--check"] if check else ["bash", "-s"],
            input=script, text=True, cwd=tmp_path,
            env={**env, **env_changes}, capture_output=True, timeout=15,
        )
        logs = list(log_directory.glob("preflight.*.log"))
        report = next((json.loads(line) for line in result.stdout.splitlines() if line.startswith('{')), None)
        return result, report, logs

    return run, bin_dir, log_directory


def test_default_render_is_pasteable_and_contains_canonical_probe():
    profile = json.loads(template.PROFILE.read_text(encoding="utf-8"))
    script = template.render_onstart(profile)
    assert profile["visibility"] == "Private" and profile["additional_ports"] == []
    assert profile["image_path_tag"].startswith("vastai/pytorch:")
    assert profile["image_path_tag"] in script and profile["registry_amd64_manifest_sha256"] in script
    assert template.PROBE.read_text(encoding="utf-8").rstrip() in script
    assert len(script.encode()) < 16_000
    assert "@CUDA_PROBE_SOURCE@" not in script
    subprocess.run(["bash", "-n"], input=script, text=True, check=True)


def test_script_repeats_without_overwriting_and_never_claims_training_readiness(fake_worker):
    run, _, log_directory = fake_worker
    result, report, logs = run()
    assert result.returncode == 0, result.stderr or result.stdout
    assert len(logs) == 1
    assert logs[0].stat().st_mode & 0o777 == 0o600
    assert log_directory.stat().st_mode & 0o777 == 0o700
    assert Path(report["workspace"]).is_dir()
    first = logs[0].read_bytes()
    assert b"NEVER_LOG_THIS" not in first
    assert report["instance_id"] == "12345" and report["kernel_boot_id"]
    assert report["state"] == "image_compute_passed"
    assert report["cuda"]["verified_device_indices"] == [0, 1]
    assert report["training_ready"] is False and report["stability_verified"] is False
    second, _, new_logs = run()
    assert second.returncode == 0 and len(new_logs) == 2
    assert logs[0].read_bytes() == first


@pytest.mark.parametrize("env,failure_stage,message", [
    ({"FAKE_NVML_ERROR": "1"}, "nvml", "Unknown Error"),
    ({"FAKE_CUDA_COUNT": "1"}, "cuda_compute", "requires at least 2"),
    ({"GPU_COUNT": "", "FAKE_CUDA_COUNT": "1"}, "cuda_compute", "requires at least 2"),
    ({"FAKE_CUDA_ERROR": "init"}, "cuda_compute", "despite NVML discovery"),
    ({"FAKE_CUDA_ERROR": "sync"}, "cuda_compute", "second device synchronization failed"),
    ({"FAKE_TORCH_VERSION": "2.11.1"}, "image_runtime", "expected PyTorch 2.11.0"),
])
def test_hardware_and_runtime_failure_is_logged_with_nonzero_exit(fake_worker, env, failure_stage, message):
    run, _, _ = fake_worker
    result, report, logs = run(**env)
    assert result.returncode == 1
    assert report["state"] == "probe_failed" and report["failed_stage"] == failure_stage
    assert message in report["error"]
    assert "exit=1" in logs[0].read_text(encoding="utf-8")


def test_workspace_floor_prevents_compute(fake_worker):
    run, _, _ = fake_worker
    result, report, _ = run(min_free_gib=10**9, FAKE_NVML_ERROR="1")
    assert result.returncode == 1 and report["failed_stage"] == "workspace"
    assert "nvml_devices" not in report and "cuda" not in report


def test_failed_automatic_probe_does_not_abort_provider_ssh_setup(fake_worker):
    run, _, _ = fake_worker
    result, report, logs = run(check=False, FAKE_NVML_ERROR="1")
    assert result.returncode == 0 and report["state"] == "probe_failed"
    assert "SSH diagnostics remain enabled" in result.stderr
    assert "exit=1" in logs[0].read_text(encoding="utf-8")


def test_timeout_cannot_be_masked_by_tee(fake_worker):
    run, bin_dir, _ = fake_worker
    _executable(bin_dir / "timeout", "#!/bin/bash\n[[ $1 == --kill-after=5s && $2 == 90s ]] || exit 2\nexit 124\n")
    result, report, logs = run()
    assert result.returncode == 124 and report is None
    assert "exit=124" in logs[0].read_text(encoding="utf-8")


def test_invalid_resource_defaults_are_rejected():
    with pytest.raises(ValueError, match="positive"):
        template.render_onstart({}, min_gpus=0)
    with pytest.raises(ValueError, match="positive"):
        template.render_onstart({}, min_free_gib=0)
