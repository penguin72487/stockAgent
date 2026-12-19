"""Offline verification of an isolated StockAgent Git candidate."""
from __future__ import annotations

from pathlib import Path
import os
import re
import subprocess
import sys

# The broad integration gate covers the shared contracts of each affected
# area. Small batches also run their edited and directly corresponding tests.
SUITES = {
    "git": ("git_content_audit", "maintain_git_daily"),
    "runtime": ("runtime_env", "agent_workflow"),
    "deployment": ("service_code_release", "registered_runtime_logs"),
    "storage": ("archive_capacity_recovery", "archived_working_sets", "packed_sqlite_delta",
                "working_parquet", "storage_migration_health", "finlab_working_storage",
                "finmind_working_storage", "personal_drive_offload", "drive_migration_spool",
                "frozen_sqlite_workspace", "storage_progress", "packing_checkpoint", "dataset_migration",
                "packed_archive_headroom", "packed_object_placement", "partitioned_publication_heads"),
    "research": ("training_lifecycle", "checkpoint_manifest", "backtest_tensor_consistency",
                 "pure_rank_loss", "tw_option_account", "futures_margin_price",
                 "tw_futures_clock_policies", "futures_market_growth", "tw_futures_account_bridge",
                 "tw_research_etf_holdings", "tw_research_release_calendar", "score_attribution",
                 "futures_asymmetric_payoff"),
    "acquisition": ("finlab_plan_access", "finmind_pacing", "finmind_incremental_history",
                    "openbb_eia_petroleum", "shioaji_us_history", "tw_liquidation_index",
                    "tw_public_official_catalogs"),
    "live": ("paper_recovery", "paper_mode_commit", "paper_journal", "tw_day_trade_cash_valuation",
             "opening_repair_journal", "live_signal_pipeline", "signal_publication_channels",
             "source_event_index", "tw_stock_simulation_execution"),
    "web": ("incremental_kv_cache", "incremental_proof_map", "training_monitor",
            "data_monitor_feature_math", "public_dashboard_readiness"),
}


# These CPU-only transactions assert that CUDA has never been initialized.
# GPU tests in a shared interpreter can legitimately initialize it. Keep one
# private interpreter for this suite, independent of collection order.
CUDA_COLD = frozenset({"test/test_completed_forward_capacity.py"})


def run_selected_tests(names: list[str]) -> int:
    """Visit test/ once even when hundreds of suites have changed."""
    import pytest

    selected = {Path(name).resolve(strict=True) for name in names}

    class SelectedFiles:
        def pytest_ignore_collect(self, collection_path):
            if collection_path.is_file() and collection_path not in selected:
                return True
            return None

    return int(pytest.main(["-q", "-rs", "--tb=short", "test"], plugins=[SelectedFiles()]))


def check_sources(names: list[str]) -> None:
    """Parse changed source/configs without executing candidate shell scripts."""
    import json
    import tomllib
    import yaml

    for file in map(Path, names):
        if file.suffix == ".py":
            compile(file.read_bytes(), str(file), "exec")
        elif file.suffix == ".json":
            json.loads(file.read_bytes())
        elif file.suffix == ".toml":
            tomllib.loads(file.read_text(encoding="utf-8"))
        elif file.suffix in {".yaml", ".yml"}:
            list(yaml.safe_load_all(file.read_bytes()))
        elif file.suffix == ".sh":
            subprocess.run(["/bin/bash", "-n", "--", str(file)], check=True)


def sandbox(checkout: Path) -> list[str]:
    """Expose only the candidate, tools and runtime. Tests get private local sockets and tmp."""
    prefix = Path(sys.prefix)
    project = "/root/stockAgent"
    args = [
        "/usr/bin/bwrap", "--die-with-parent", "--new-session", "--unshare-all",
        # Release-integrity fixtures exercise tampering inside a read-only
        # synthetic release. Only the isolated user namespace needs this bit.
        "--clearenv", "--cap-drop", "ALL", "--cap-add", "CAP_DAC_OVERRIDE",
        "--ro-bind", "/usr", "/usr",
        "--symlink", "usr/bin", "/bin", "--symlink", "usr/sbin", "/sbin",
        "--symlink", "usr/lib", "/lib", "--symlink", "usr/lib64", "/lib64",
        "--dev", "/dev", "--dev-bind-try", "/dev/dxg", "/dev/dxg",
        "--tmpfs", "/dev/shm", "--proc", "/proc", "--ro-bind", "/sys", "/sys",
        "--tmpfs", "/tmp", "--tmpfs", "/run", "--dir", "/var/tmp",
        "--dir", "/root", "--dir", "/root/.cache",
    ]
    for name in ("ld.so.cache", "localtime", "fonts", "passwd", "group", "nsswitch.conf", "hosts", "alternatives"):
        args.extend(("--ro-bind-try", f"/etc/{name}", f"/etc/{name}"))
    if not prefix.is_relative_to("/usr"):
        args.extend(("--ro-bind", str(prefix), str(prefix)))
    browsers = str(Path.home() / ".cache/ms-playwright")
    args.extend(("--ro-bind-try", browsers, "/root/.cache/ms-playwright"))
    args.extend(("--bind", str(checkout), project, "--chdir", project,
                 "--ro-bind", str(Path(__file__).resolve()), "/daily-checks.py"))
    for key, value in {
        "PATH": f"{prefix}/bin:/usr/bin:/bin:/usr/lib/wsl/lib",
        "LANG": "C.UTF-8", "TZ": "Asia/Taipei", "PYTHONPATH": project,
        "FINTECH_ENV_PATH": str(prefix), "GIT_TERMINAL_PROMPT": "0",
        "GIT_CONFIG_NOSYSTEM": "1",
        "PLAYWRIGHT_BROWSERS_PATH": "/root/.cache/ms-playwright",
    }.items():
        args.extend(("--setenv", key, value))
    return [*args, "--"]


def run_check(checkout: Path, argv: list[str], log: Path, *, timeout: int = 3600) -> dict:
    with log.open("xb") as output:
        completed = subprocess.run([*sandbox(checkout), *argv], cwd=checkout,
                                   stdin=subprocess.DEVNULL, stdout=output,
                                   stderr=subprocess.STDOUT, timeout=timeout)
    summary = {"exit_code": completed.returncode, "log": str(log)}
    with log.open("rb") as stream:
        stream.seek(max(0, log.stat().st_size - 8192))
        tail = stream.read().decode(errors="replace")
    for field in ("passed", "skipped", "failed"):
        matches = re.findall(rf"\b(\d+) {field}\b", tail)
        if matches:
            summary[field] = int(matches[-1])
    for field, count in re.findall(r"(?m)^ℹ (pass|skipped|fail) (\d+)$", tail):
        summary[{"pass": "passed", "skipped": "skipped", "fail": "failed"}[field]] = int(count)
    return summary


def verify_candidate(checkout: Path, changed: set[str], topics: set[str],
                     logs: Path, checks: dict) -> bool:
    """Run the selected checks against the candidate in a private workspace."""
    def check(name: str, argv: list[str]) -> bool:
        checks[name] = run_check(checkout, argv, logs / f"{name}.log")
        return checks[name]["exit_code"] == 0

    modules = {f"test/test_{name}.py" for area in topics | {"git"} for name in SUITES.get(area, ())}
    direct = {f"test/test_{Path(path).stem.removeprefix('test_')}.py" for path in changed
              if path.endswith(".py")}
    direct = {name for name in direct if (checkout / name).is_file()}
    if len(direct) <= 64:
        modules.update(direct)
    checks["python_suites"] = sorted(modules)
    checks["matching_modules"] = len(direct)
    # Parse changed sources and configs even for large batches.
    files = sorted(name for name in changed if (checkout / name).is_file())
    checks["source_count"] = len(files)
    if not check("sources", [sys.executable, "-I", "/daily-checks.py", "--sources", *files]):
        return False
    if "research" in topics and not check(
            "cuda", [sys.executable, "scripts/check_environment.py", "--require-cuda", "--strict"]):
        return False
    browser = {name for name in files if name.startswith("test/") and name.endswith((".mjs", ".cjs"))}
    if "web" in topics:
        browser.update({"test/test_time_axis.mjs", "test/test_feature_page_contract.mjs",
                        "test/test_acquisition_requests.mjs"})
    if browser:
        checks["node_suites"] = sorted(browser)
        if not check("node", ["node", "--test", *sorted(browser)]):
            return False
        if not checks["node"].get("passed"):
            return False
    cold = modules & CUDA_COLD
    if cold:
        checks["cuda_cold_suites"] = sorted(cold)
        if not check("pytest_cold", [sys.executable, "/daily-checks.py", "--cuda-cold", *sorted(cold)]):
            return False
        if not checks["pytest_cold"].get("passed"):
            return False
    # The unchanged GPU and Git checks remain in the normal environment.
    if not check("pytest", [sys.executable, "/daily-checks.py", *sorted(modules - cold)]):
        return False
    return checks["pytest"].get("passed", 0) > 0


if __name__ == "__main__":
    if sys.argv[1:2] == ["--sources"]:
        check_sources(sys.argv[2:])
        raise SystemExit(0)
    if sys.argv[1:2] == ["--cuda-cold"]:
        names = sys.argv[2:]
        if not names or not set(names) <= CUDA_COLD:
            raise SystemExit("unexpected CUDA-cold suite")
        os.environ["CUDA_VISIBLE_DEVICES"] = ""
        raise SystemExit(run_selected_tests(names))
    raise SystemExit(run_selected_tests(sys.argv[1:]))
