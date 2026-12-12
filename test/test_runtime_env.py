from __future__ import annotations

import os
import re
import shlex
import subprocess
import sys
from pathlib import Path

import pytest

from stockagent.runtime_env import normalize_cuda_env, normalize_python_env


def test_unattended_publication_bootstrap_resolves_enrollment_without_windows_or_api(tmp_path):
    import json
    root = Path(__file__).resolve().parents[1]
    (tmp_path / "configs").mkdir()
    (tmp_path / "configs/training_rescue.json").write_text(json.dumps({
        "contract": "stockagent.training_rescue.v1", "schema_version": 1,
        "windows_distribution": "registered-node",
    }))
    environment = dict(os.environ, PYTHON_BIN=sys.executable, FINTECH_ENV_PATH=sys.prefix)
    environment.pop("WSL_DISTRO_NAME", None)
    result = subprocess.run([
        "bash", "-c", 'source scripts/runtime_env.sh; uname() { printf "microsoft\\n"; }; '
        'ensure_enrolled_wsl_identity "$1"; printf "%s\\n" "$WSL_DISTRO_NAME"', "--", str(tmp_path),
    ], cwd=root, env=environment, capture_output=True, text=True, check=True)
    assert result.stdout.strip() == "registered-node"


def test_supervised_python_replaces_shell_and_preserves_runtime_discovery():
    root = Path(__file__).resolve().parents[1]
    env = {**os.environ, 'PYTHON_BIN': sys.executable, 'FINTECH_ENV_PATH': sys.prefix}
    result = subprocess.run(['bash', '-c', 'source scripts/runtime_env.sh; printf "%s\\n" "$$"; '
        'exec_fintech_python -c "import os; print(os.getpid())"; exit 99'],
        cwd=root, env=env, capture_output=True, text=True, check=True)
    pids = result.stdout.strip().splitlines()
    assert len(pids) == 2 and pids[0] == pids[1]


def test_wsl_publication_bootstrap_restores_native_reader_with_existing_identity():
    executable = Path("/mnt/c/Windows/System32/WindowsPowerShell/v1.0/powershell.exe")
    if not executable.is_file():
        pytest.skip("native WSL bridge is not installed")
    root = Path(__file__).resolve().parents[1]
    env = dict(os.environ, PATH="/usr/bin:/bin", WSL_DISTRO_NAME="registered-node",
               PYTHON_BIN=sys.executable, FINTECH_ENV_PATH=sys.prefix)
    result = subprocess.run([
        "bash", "-c", 'source scripts/runtime_env.sh; uname() { printf "microsoft\\n"; }; '
        'ensure_enrolled_wsl_identity "$1"; command -v powershell.exe', "--", str(root),
    ], cwd=root, env=env, capture_output=True, text=True, check=True)
    assert result.stdout.strip() == str(executable)


@pytest.mark.parametrize('mode', ['daily', 'intraday', 'features', 'backfill'])
@pytest.mark.parametrize('bootstrap_exit,capacity_exit,expected_exit,expected_order', [
    (0, 0, 0, ['interop', 'capacity', 'settings', 'credential-audit', 'downloader']),
    (65, 0, 75, ['interop']),
    (0, 75, 75, ['interop', 'capacity']),
    (0, 2, 2, ['interop', 'capacity']),
])
def test_registered_refresh_initializes_before_capacity_credentials_and_provider(
    tmp_path, mode, bootstrap_exit, capacity_exit, expected_exit, expected_order,
):
    root = Path(__file__).resolve().parents[1]
    scripts = tmp_path / 'scripts'
    scripts.mkdir()
    entrypoint = scripts / 'run_registered_data_refresh.sh'
    entrypoint.write_text((root / 'scripts/run_registered_data_refresh.sh').read_text())
    (scripts/'registered_refresh_settings.py').write_bytes((root/'scripts/registered_refresh_settings.py').read_bytes())
    (scripts / 'runtime_env.sh').write_text(f'''
ensure_enrolled_wsl_identity() {{
  [[ "$1" == "$PWD" ]] || return 99
  printf 'interop\\n' >> work-order
  return {bootstrap_exit}
}}
run_fintech_python() {{
  if [[ "$1" == "-m" && "$2" == "scripts.registered_refresh_settings" ]]; then
    printf 'settings\\n' >> work-order
    PYTHONPATH={shlex.quote(str(root))} {shlex.quote(sys.executable)} scripts/registered_refresh_settings.py
    return $?
  fi
  if [[ "$1" == "$PWD/scripts/audit_data_credentials.py" ]]; then
    printf 'credential-audit\\n' >> work-order
    return 0
  fi
  [[ "$1" == "$PWD/scripts/check_acquisition_capacity.py" && "$2" == "--path" && "$3" == "$PWD" ]] || return 98
  printf 'capacity\\n' >> work-order
  return {capacity_exit}
}}
''')
    (tmp_path / '.env').write_text("CRYPTO_BACKGROUND_LOCK_WAIT_SECONDS=37\nprintf 'executed as shell' >> work-order\n")
    downloader = tmp_path / 'downloader/run_daily_all_markets.sh'
    downloader.parent.mkdir()
    downloader.write_text("#!/usr/bin/env bash\n[[ \"$CRYPTO_BACKGROUND_LOCK_WAIT_SECONDS\" == 37 ]] || exit 97\nprintf 'downloader\\n' >> work-order\n")
    downloader.chmod(0o700)
    result = subprocess.run(['bash', str(entrypoint), mode], cwd=tmp_path,
                            capture_output=True, text=True, timeout=10)
    assert result.returncode == expected_exit, result.stdout + result.stderr
    assert (tmp_path / 'work-order').read_text().splitlines() == expected_order


@pytest.mark.parametrize('capacity,bybit,okx,exit_status', [
    (75, 0, 0, 75), (0, 0, 0, 0), (0, 75, 0, 75), (0, 75, 1, 1),
])
def test_crypto_daily_uses_venue_locks_and_propagates_retry(tmp_path, capacity, bybit, okx, exit_status):
    root = Path(__file__).resolve().parents[1]
    unit = (root / 'deploy/systemd/stockagent-registered-data-crypto-daily.service.in').read_text()
    wait = int(re.search(r'CRYPTO_DAILY_LOCK_WAIT_SECONDS=(\d+)', unit)[1])
    timeout = int(re.search(r'TimeoutStartSec=(\d+)min', unit)[1]) * 60
    assert 2 * wait < timeout and wait >= 1800
    assert 'RestartForceExitStatus=75' in unit
    scripts = tmp_path / 'scripts'
    scripts.mkdir()
    entrypoint = scripts / 'run_registered_data_refresh.sh'
    entrypoint.write_bytes((root / 'scripts' / entrypoint.name).read_bytes())
    (scripts / 'runtime_env.sh').write_text(f'''
ensure_enrolled_wsl_identity() {{ return 0; }}
run_fintech_python() {{
  if [[ "$1" == "$PWD/scripts/check_acquisition_capacity.py" ]]; then
    [[ "$4" == "--crypto-daily" ]] || return 99
    return {capacity}
  fi
  [[ "$1" == -m && "$2" == downloader.materialize_ohlcv_daily ]] || return 98
  case "$8" in
    binance) rc=0 ;;
    okx) rc={okx} ;;
    bybit) rc={bybit} ;;
    *) return 97 ;;
  esac
  printf '%s\\n' "$@" >> "$8.args"
  return "$rc"
}}
''')
    result = subprocess.run(['bash', str(entrypoint), 'crypto-daily'], cwd=tmp_path,
                            env={**os.environ, 'CRYPTO_DAILY_LOCK_WAIT_SECONDS': str(wait)},
                            capture_output=True, text=True, timeout=10)
    assert result.returncode == exit_status, result.stdout + result.stderr
    calls = {p.stem: p.read_text().splitlines() for p in tmp_path.glob('*.args')}
    assert set(calls) == (set() if capacity else {'binance', 'okx', 'bybit'})
    for provider, args in calls.items():
        assert args.count('--immutable-source-snapshot') == 1
        assert args[args.index('--input-dir') + 1] == f'data_{provider}/1m'
        assert args[args.index('--lock-timeout-seconds') + 1] == str(wait)


def test_coda_runner_shell_and_config_attribute_contract() -> None:
    repo_root = Path(__file__).resolve().parents[1]
    runner = repo_root / "coda_runner.sh"

    subprocess.run(["bash", "-n", str(runner)], check=True)
    source = runner.read_text(encoding="utf-8")
    removed_attribute_patterns = (
        r"\.environment\.conda_env(?![A-Za-z0-9_])",
        r"\.training\.batch_size(?![A-Za-z0-9_])",
    )
    for pattern in removed_attribute_patterns:
        assert re.search(pattern, source) is None, f"removed config attribute remains: {pattern}"


def test_normalize_cuda_env_makes_cuda_path_and_home_match(monkeypatch, tmp_path: Path) -> None:
    cuda_root = tmp_path / "env" / "targets" / "x86_64-linux"
    include_dir = cuda_root / "include"
    include_dir.mkdir(parents=True)
    (include_dir / "cuda_runtime.h").write_text("", encoding="utf-8")
    other_root = tmp_path / "other"
    other_root.mkdir()

    monkeypatch.setenv("STOCKAGENT_CUDA_ROOT", str(cuda_root))
    monkeypatch.setenv("CUDA_PATH", str(cuda_root))
    monkeypatch.setenv("CUDA_HOME", str(other_root))

    selected = normalize_cuda_env()

    assert selected == cuda_root
    assert os.environ["CUDA_PATH"] == str(cuda_root)
    assert os.environ["CUDA_HOME"] == str(cuda_root)
    assert os.environ["CUDAToolkit_ROOT"] == str(cuda_root)


def test_normalize_python_env_removes_inherited_conda_prefix(monkeypatch, tmp_path: Path) -> None:
    selected = tmp_path / "fintech"
    inherited = tmp_path / "main"
    (selected / "bin").mkdir(parents=True)
    (selected / "conda-meta").mkdir()
    (inherited / "bin").mkdir(parents=True)

    monkeypatch.setattr(sys, "prefix", str(selected))
    monkeypatch.setattr(sys, "executable", str(selected / "bin" / "python"))
    monkeypatch.setenv("CONDA_PREFIX", str(inherited))
    monkeypatch.setenv("CONDA_DEFAULT_ENV", "main")
    monkeypatch.setenv("PATH", f"{inherited / 'bin'}:/usr/bin")

    prefix = normalize_python_env()

    assert prefix == selected.resolve()
    assert os.environ["CONDA_PREFIX"] == str(selected.resolve())
    assert os.environ["CONDA_DEFAULT_ENV"] == "fintech"
    assert os.environ["PATH"].split(os.pathsep)[0] == str(selected / "bin")
    assert str(inherited / "bin") not in os.environ["PATH"].split(os.pathsep)


def test_shell_runtime_uses_python_override_as_single_source_of_truth(tmp_path: Path) -> None:
    repo_root = Path(__file__).resolve().parents[1]
    selected = tmp_path / "selected" / "fintech"
    inherited = tmp_path / "inherited" / "main"
    other = tmp_path / "other" / "fintech"
    for prefix in (selected, inherited, other):
        (prefix / "bin").mkdir(parents=True)
    (selected / "bin" / "python").write_text("#!/bin/sh\nexit 0\n", encoding="utf-8")
    (selected / "bin" / "python").chmod(0o755)
    (other / "bin" / "python").write_text("#!/bin/sh\nexit 0\n", encoding="utf-8")
    (other / "bin" / "python").chmod(0o755)
    cuda_root = selected / "targets" / "x86_64-linux"
    (cuda_root / "include").mkdir(parents=True)
    (cuda_root / "include" / "cuda_runtime.h").write_text("", encoding="utf-8")

    command = r'''
source "$1/scripts/runtime_env.sh"
printf '%s\n%s\n%s\n%s\n%s\n' \
  "$PYTHON_BIN" "$FINTECH_ENV_PATH" "$CONDA_PREFIX" "$CUDA_HOME" "$PATH"
'''
    env = {
        **os.environ,
        "PYTHON_BIN": str(selected / "bin" / "python"),
        "FINTECH_ENV_PATH": str(other),
        "CONDA_PREFIX": str(inherited),
        "CONDA_DEFAULT_ENV": "main",
        "PATH": f"{inherited / 'bin'}:/usr/bin:/bin",
        "CUDA_HOME": "/does/not/exist",
        "CUDA_PATH": "/also/invalid",
    }
    result = subprocess.run(
        ["bash", "-c", command, "bash", str(repo_root)],
        check=True,
        capture_output=True,
        text=True,
        env=env,
    )
    python, prefix, conda_prefix, cuda_home, path = result.stdout.splitlines()

    assert python == str(selected / "bin" / "python")
    assert prefix == str(selected)
    assert conda_prefix == str(selected)
    assert cuda_home == str(cuda_root)
    assert path.split(":")[0] == str(selected / "bin")
    assert str(inherited / "bin") not in path.split(":")


def test_shell_runtime_can_be_sourced_without_home() -> None:
    repo_root = Path(__file__).resolve().parents[1]
    command = r'''
set -u
source "$1/scripts/runtime_env.sh"
printf 'runtime-ready\n'
'''
    result = subprocess.run(
        ["/bin/bash", "-c", command, "bash", str(repo_root)],
        check=True,
        capture_output=True,
        text=True,
        env={"PATH": "/usr/bin:/bin"},
    )

    assert result.stdout == "runtime-ready\n"


@pytest.mark.parametrize('explicit_python', [False, True])
def test_explicit_symlinked_virtual_role_keeps_its_environment(tmp_path, explicit_python):
    repo_root = Path(__file__).resolve().parents[1]
    role = tmp_path / 'control role'
    subprocess.run([sys.executable, '-m', 'venv', '--without-pip', str(role)], check=True)
    assert (role / 'bin/python').is_symlink()
    environment = {**os.environ, 'FINTECH_ENV_PATH': str(role),
                   'CONDA_PREFIX': sys.prefix, 'CONDA_DEFAULT_ENV': 'fintech'}
    environment.pop('PYTHON_BIN', None)
    if explicit_python:
        environment['PYTHON_BIN'] = str(role / 'bin/python')
    shell = '''
set -e
source "$1/scripts/runtime_env.sh"
printf '%s\\n' "$FINTECH_ENV_PATH"
run_fintech_python -c 'import sys; print(sys.prefix); print(sys.base_prefix)'
'''
    result = subprocess.run(['bash', '-c', shell, 'bash', str(repo_root)], env=environment,
                            text=True, capture_output=True, check=True)
    selected, actual, base = result.stdout.splitlines()
    assert selected == actual == str(role)
    assert base != actual


def test_cuml_umap_uses_random_init_to_avoid_spectral_fallback_warning(monkeypatch) -> None:
    from stockagent.backtest import gpu_plot

    captured: dict[str, object] = {}

    class FakeUMAP:
        def __init__(self, **kwargs) -> None:
            captured.update(kwargs)

    monkeypatch.setattr(gpu_plot, "_import_cuml_umap", lambda: FakeUMAP)

    reducer = gpu_plot._new_cuml_umap(n_components=2, n_neighbors=3)

    assert isinstance(reducer, FakeUMAP)
    assert captured["init"] == "random"
    assert captured["n_components"] == 2
    assert captured["n_neighbors"] == 3
