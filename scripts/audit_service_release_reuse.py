"""Read-only, bounded reuse experiment on explicitly pinned service releases.

The originals remain the sole recovery and runtime authority. This verifies
code-only round trips from the existing ZIPs using a private, disposable pool.
No service mounts, mutable data, private inputs or production cache are copied.
"""
from __future__ import annotations

import argparse
import hashlib
import json
from pathlib import Path, PurePosixPath
import re
import shutil
import stat
import sys
import tempfile
import time
import zipfile

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from stockagent.live import service_code_release as release
from stockagent.runtime_identity import verify_source_release

MIB = 1024**2
POOL_LIMIT = 256 * MIB
RELEASE_ID = re.compile(r"[0-9]{8}T[0-9]{6}Z-[0-9a-f]{12}")
RELEASE_DIR = "artifacts/operations/service_code_releases"


def _check_generation(receipt: Path) -> tuple:
    """Reject special/linked files before invoking the regular file verifier."""
    generation = release.frozen_generation(receipt)
    for _, _, _, _, _, _, mode, links in generation:
        if mode & 0o222 or not (stat.S_ISDIR(mode) or stat.S_ISREG(mode) and links == 1):
            raise ValueError("unsealed or redirected release")
    return generation


def _member_name(name: str) -> None:
    path = PurePosixPath(name)
    if (not name or path.is_absolute() or str(path) != name or "\\" in name
            or path.parts == () or name.endswith((".pyc", ".pyo"))
            or any(part.startswith(".") or part == "__pycache__" for part in path.parts)):
        raise ValueError("invalid code member")


def _restore(receipt: Path, root: Path, pool: dict, scratch: Path,
             totals: dict) -> dict:
    release_dir = receipt.parent
    bundle = release_dir / "source.zip"
    if (release_dir.resolve(strict=True) != release_dir
            or (release_dir / "source").is_symlink()):
        raise ValueError("redirected release directory")
    generation = _check_generation(receipt)
    if receipt.stat().st_size > 8 * MIB or bundle.stat().st_size > 160 * MIB:
        raise ValueError("oversized release control or archive")
    value = json.loads(receipt.read_bytes())
    files = value["code"]["files"]
    if not 1 <= len(files) <= 8192 or files != value["source_bundle"]["files"]:
        raise ValueError("invalid release inventory")
    for name in files:
        _member_name(name)
    original = release.verify_frozen_source(receipt, root)
    start = time.monotonic()
    added = 0
    with tempfile.TemporaryDirectory(dir=scratch) as folder, zipfile.ZipFile(bundle) as archive:
        dest = Path(folder)
        entries = archive.infolist()
        if (len(entries) != len(files) or {entry.filename for entry in entries} != set(files)
                or sum(entry.file_size for entry in entries) > 128 * MIB):
            raise ValueError("ZIP membership or size mismatch")
        for entry in entries:
            name = entry.filename
            if (entry.orig_filename != name or entry.is_dir() or entry.file_size > 2 * MIB
                    or not stat.S_ISREG(entry.external_attr >> 16)):
                raise ValueError("invalid ZIP member")
            body = archive.read(entry)
            src = (release_dir / "source" / name).lstat()
            if (len(body) != src.st_size or hashlib.sha256(body).hexdigest() != files[name]
                    or not stat.S_ISREG(src.st_mode) or src.st_nlink != 1):
                raise ValueError("ZIP member differs from sealed source")
            mode = stat.S_IMODE(src.st_mode)
            if mode not in (0o444, 0o555):
                raise ValueError("unsupported source mode")
            key = (name, files[name], mode, src.st_uid, src.st_gid, src.st_size)
            totals["source_allocated_bytes"] += src.st_blocks * 512
            if key not in pool:
                if totals["pool_allocated_bytes"] + len(body) + 4096 > POOL_LIMIT:
                    raise ValueError("scratch pool budget exceeded")
                blob = scratch / f"blob-{len(pool)}"
                with blob.open("xb") as stream:
                    stream.write(body)
                blob.chmod(0o400)
                pool[key] = blob
                totals["pool_allocated_bytes"] += blob.stat().st_blocks * 512
                totals["one_per_key_source_estimate_bytes"] += src.st_blocks * 512
                added += 1
            path = dest / name
            path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
            with pool[key].open("rb") as source, path.open("xb") as target:
                shutil.copyfileobj(source, target)
            path.chmod(mode)
            restored = path.lstat()
            if (restored.st_nlink != 1 or stat.S_IMODE(restored.st_mode) != mode
                    or (restored.st_uid, restored.st_gid) != (src.st_uid, src.st_gid)):
                raise ValueError("independent member metadata differs")
        if {p.relative_to(dest).as_posix() for p in dest.rglob("*") if p.is_file()} != set(files):
            raise ValueError("restored membership differs")
        checked = verify_source_release(receipt, dest)
        if any(checked[k] != original[k] for k in checked):
            raise ValueError("restored source identity differs")
    if _check_generation(receipt) != generation:
        raise RuntimeError("release changed during audit")
    if value.get("public_ui") is not None:
        release.verified_public_assets(root, value["public_ui"])
    totals["restored_members"] += len(files)
    totals["retained_zip_allocated_bytes"] += bundle.stat().st_blocks * 512
    return {"release": release_dir.name, "receipt_sha256": checked["receipt_sha256"],
            "source_sha256": checked["source_sha256"], "zip_sha256": checked["source_bundle_sha256"],
            "members": len(files), "new_keys": added, "reused_keys": len(files) - added,
            "round_trip_seconds": round(time.monotonic() - start, 4)}


def _scratch_base() -> Path:
    ram = Path("/dev/shm")
    if ram.resolve(strict=True) != ram or not ram.is_mount() or shutil.disk_usage(ram).free < 1024 * MIB:
        raise ValueError("insufficient isolated scratch")
    return ram


def audit(root: Path, ids: list[str]) -> dict:
    if (not 2 <= len(ids) <= 16 or len(set(ids)) != len(ids)
            or any(not RELEASE_ID.fullmatch(name) for name in ids)):
        raise ValueError("select 2 to 16 unique release IDs")
    start = time.monotonic()
    totals = dict(source_allocated_bytes=0, one_per_key_source_estimate_bytes=0,
                  pool_allocated_bytes=0, restored_members=0, retained_zip_allocated_bytes=0)
    directory = root.resolve() / RELEASE_DIR
    with tempfile.TemporaryDirectory(dir=_scratch_base(), prefix="stockagent-reuse-") as scratch:
        pool = {}
        rows = [_restore(directory / name / "release.json", root.resolve(), pool, Path(scratch), totals)
                for name in ids]
    return {"schema_version": 1, "scope": "offline_code_members_only",
            "status": "verified_private_round_trip", "releases": rows,
            "distinct_member_keys": len(pool), **totals,
            "estimated_source_difference_bytes": (totals["source_allocated_bytes"]
                                                  - totals["one_per_key_source_estimate_bytes"]),
            "exclusions": ["service activation", "public UI restoration", "live inputs",
                           "directory and index overhead", "timestamps and extended attributes"],
            "retirement_authorized": False, "production_bytes_reclaimed": 0,
            "elapsed_seconds": round(time.monotonic() - start, 4)}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("releases", nargs="+", help="Explicit pinned service release IDs (2 to 16)")
    args = parser.parse_args()
    print(json.dumps(audit(ROOT, args.releases), indent=2))


if __name__ == "__main__":
    main()
