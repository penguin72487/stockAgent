"""Allocation/kernel probe shared by the project and checkout-free GPU checks."""
from __future__ import annotations

import os


def torch_cuda_report(torch, *, require_cuda: bool, minimum_devices: int = 1) -> tuple[dict, list[str]]:
    """Separate NVML discovery from initialized, executable CUDA devices.

    CUDA visibility is inherited before this process imports Torch and is never
    changed here. Run this in an isolated process before starting a trainer.
    """
    info = {
        "cuda_available": False,
        "cuda_version": torch.version.cuda,
        "device_count": 0,
        "devices": [],
        "cuda_runtime_initialized": False,
        "cuda_compute_verified": False,
        "verified_device_indices": [],
        "cuda_visible_devices": os.environ.get("CUDA_VISIBLE_DEVICES"),
        "minimum_cuda_devices": minimum_devices if require_cuda else None,
        "probe_errors": [],
        "probe_contract": "initialized_compute_cuda_preflight_v2",
    }

    def error(stage: str, exc: Exception) -> None:
        info["probe_errors"].append({"stage": stage, "type": type(exc).__name__, "message": str(exc)})

    available = False
    try:
        available = bool(torch.cuda.is_available())
    except Exception as exc:
        error("availability", exc)
    try:
        info["device_count"] = int(torch.cuda.device_count())
    except Exception as exc:
        error("discovery", exc)
    count = info["device_count"]
    if not available or count <= 0 or info["probe_errors"]:
        reasons = [f"CUDA {item['stage']} failed: {item['type']}: {item['message']}"
                   for item in info["probe_errors"]]
        if require_cuda or count > 0:
            reasons.append(f"CUDA compute is unavailable; discovered devices={count}. "
                           "NVML device discovery is not proof of CUDA initialization.")
        return info, reasons
    if require_cuda and count < minimum_devices:
        return info, [f"CUDA requires at least {minimum_devices} devices; discovered {count}"]
    try:
        torch.cuda.init()
        info["cuda_runtime_initialized"] = True
    except Exception as exc:
        error("initialization", exc)
    if info["cuda_runtime_initialized"]:
        for index in range(count):
            try:
                name = torch.cuda.get_device_name(index)
                info["devices"].append(name)
                if require_cuda:
                    value = torch.ones(1, device=f"cuda:{index}")
                    torch.cuda.synchronize(index)
                    if float(value.item()) != 1.0:
                        raise RuntimeError("one-element CUDA allocation/kernel verification failed")
                    info["verified_device_indices"].append(index)
                    del value
            except Exception as exc:
                error(f"device:{index}", exc)
                break
    info["cuda_compute_verified"] = bool(require_cuda and len(info["verified_device_indices"]) == count)
    info["cuda_available"] = bool(info["cuda_runtime_initialized"] and not info["probe_errors"])
    reasons = [f"CUDA {item['stage']} failed: {item['type']}: {item['message']}"
               for item in info["probe_errors"]]
    return info, reasons
