"""Read a restored tree through the original verifier and a trusted package.

Use a private, read-only Linux namespace containing ONLY the recovered
releases at the original workspace path. No checkout, service, user input,
or imported code from that tree is required. This produces local evidence,
not a remote acknowledgment, activation or authorization to remove files.
"""

from __future__ import annotations

from collections.abc import Iterator
from contextlib import contextmanager
import os
from pathlib import Path

from stockagent.data_sync import release_capsule_store as storage
from stockagent.data_sync import release_capsule_verify as wire
from stockagent.live import service_code_release as owner
from stockagent.live import service_release_layout as layout
from stockagent.live import service_release_restore as restore

_BASE = Path("artifacts/operations/service_code_releases")


def _require(ok: bool) -> None:
    if not ok:
        raise ValueError("inconsistent offline readback or trusted identity")


def _readonly(path: Path) -> bool:
    return bool(os.statvfs(path).f_flag & os.ST_RDONLY)


def _workspace(root: Path) -> tuple:
    # Never run the legacy verifier over a live checkout or a writable mount.
    chain = []
    path = root
    for part in (*_BASE.parts, None):
        _require(path.resolve(strict=True) == path and _readonly(path))
        fd = os.open(path, layout._DIRECTORY)
        try:
            st = os.fstat(fd)
            _require(os.path.samestat(st, path.lstat()))
            chain.append(layout._identity(st))
            if part is not None:
                _require(os.listdir(fd) == [part])
                path /= part
        finally:
            os.close(fd)
    return tuple(chain)


def _request(package, expected: str) -> dict:
    # An asset-only owner has no source pin. Its complete receipt is still
    # part of the original request, even if the UI bytes were unchanged.
    agreed = {rid: pin["receipt_sha256"] for rid, pin in package.pins.items()}
    assets = {
        rid: wire._sha(package._read("receipts/" + rid))
        for rid in sorted(package.owners)
    }
    _require(all(agreed[rid] == assets[rid] for rid in agreed.keys() & assets.keys()))
    body = wire._encode(dict(schema=1, releases=agreed, ui_owners=assets))
    _require(wire._sha(body) == expected)
    return assets


def _native(root: Path, package) -> dict:
    proofs = {}
    for rid, pin in package.pins.items():
        value = owner.verify_frozen_source(root / _BASE / rid / "release.json", root)
        count = value["verified_file_count"]
        expected = wire._document(package._read("receipts/" + rid))
        _require(
            value["source_files_verified"] is True
            and value["loaded_service_revision_verified"] is False
            and value["data_publication"] is False
            and value["receipt_sha256"] == pin["receipt_sha256"]
            and value["source_sha256"] == pin["source_sha256"]
            and value["source_bundle_sha256"] == pin["zip_sha256"]
            and value.get("public_ui_sha256") == pin["ui_sha256"]
            and type(count) is int
            and count == len(expected["code"]["files"])
        )
        proofs[rid] = dict(pin, code_files=count)
    return proofs


def check_restored_release(
    store: storage.CapsuleStore,
    *,
    pin: storage.CapsulePin,
    request_sha256: str,
    workspace: Path,
) -> dict:
    """Join independently approved request and transport hashes to actual files.

    Supply a separate read-only mount for each store directory and expose
    releases/ at the original canonical name in a minimal, read-only workspace.
    Keep the staging volume quiescent throughout. No files are written.
    """
    with _validated_readback(
        store, pin=pin, request_sha256=request_sha256, workspace=workspace
    ) as report:
        return report


@contextmanager
def _validated_readback(
    store: storage.CapsuleStore,
    *,
    pin: storage.CapsulePin,
    request_sha256: str,
    workspace: Path,
) -> Iterator[dict]:
    """Seal the observation only after all offline decisions finish.

    Keep store descriptors and generation checks live through the caller's
    read-only work. No result may be published until the context exits.
    """
    _require(
        wire._digest(request_sha256)
        and workspace.is_absolute()
        and workspace.anchor == "/"
        and len(workspace.parts) > 1
        and ".." not in workspace.parts
    )
    folders = store.objects, store.receipts
    for folder in folders:
        _require(
            not workspace.is_relative_to(folder)
            and not folder.is_relative_to(workspace)
            and _readonly(folder)
        )
    generation = _workspace(workspace)
    base = workspace / _BASE
    with storage._directories(*folders) as (objects, receipts):
        control, blocks, entries = store._open(objects, receipts, pin)
        for entry in entries:
            _require(_readonly(Path(f"/proc/self/fd/{entry.directory}") / entry.name))
        meta = wire._metadata(control.metadata, pin, control.raw_size)
        package = restore._Package(
            wire._View(blocks, control.raw_size), meta, workspace
        )
        assets = _request(package, request_sha256)
        # Byte and metadata comparison precedes any legacy path-based reads.
        observed = restore._visit(base, package, workers=1, create=False)
        _require(all(_readonly(base / name) for name in observed))
        restore._check_entries(entries)
        proofs = _native(workspace, package)
        yield dict(
            schema=1,
            scope="offline_native_readback",
            request_sha256=request_sha256,
            raw_sha256=pin.raw_sha256,
            receipt_sha256=pin.receipt_sha256,
            blob_sha256=control.blob,
            metadata_sha256=wire._sha(control.metadata),
            index_sha256=meta["index_sha256"],
            owner_proofs=proofs,
            ui_receipts=assets,
            code_files=sum(p["code_files"] for p in proofs.values()),
            tree_entries=len(observed) + 1,
            container_clock_ns=restore._CONTAINER_NS,
            service_activated=False,
            remote_ack=False,
        )
        for name, prior in observed.items():
            _require(_readonly(base / name))
            _require(layout._identity((base / name).lstat()) == prior)
        _require(_workspace(workspace) == generation)
        for folder in folders:
            _require(_readonly(folder))
        for entry in entries:
            _require(_readonly(Path(f"/proc/self/fd/{entry.directory}") / entry.name))
        restore._check_entries(entries)
