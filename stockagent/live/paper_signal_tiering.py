"""The file-format cutover of the TW signal journal, not a financial commit.

An operator must hold the paper control lease and stop its canonical writer
before exchange/rollback. No trades, state checkpoint, or financial ACK are
authored here. Keeping the old projection makes every install phase reversible
until the native writer appends to the new epoch.
"""
from __future__ import annotations

import json
import os
from pathlib import Path
import stat

from downloader.artifact_io import atomic_write_json
from stockagent.live import paper_journal as journal


CONTRACT = "paper_closed_signal_storage_cutover_v1"
INTENT = "signal-layout-install.json"


def _member(path: Path) -> tuple[int, ...]:
    info = path.lstat()
    if not stat.S_ISREG(info.st_mode) or path.resolve(strict=True) != path:
        raise ValueError(f"expected an exact regular file: {path.name}")
    return journal._generation(info)


def _role(path: Path) -> Path:
    if path.resolve(strict=True) != path or not path.is_dir() or path.stat().st_uid != os.geteuid():
        raise ValueError("invalid signal journal owner directory")
    return path


def _mount_id(path: Path) -> int:
    # Linux permits separate bind mounts of one ext4 device, but link/rename
    # across those mount identities still fail with EXDEV.
    fd = os.open(path, os.O_RDONLY | os.O_NONBLOCK | os.O_NOFOLLOW)
    try:
        for line in Path(f"/proc/self/fdinfo/{fd}").read_text().splitlines():
            if line.startswith("mnt_id:"):
                return int(line.split(":", 1)[1])
        raise OSError("cannot prove atomic signal exchange mount identity")
    finally:
        os.close(fd)


def stage_install(root: Path, work: Path, staged: dict, restored: dict) -> dict:
    """Prepare a detached sparse inode and import only immutable objects.

    After the restore oracle accepted the candidate's full body, reusing its
    exact head plus verified encoded members is sufficient. No mutable writer
    input or head is changed. Active readers still see the old raw file.
    """
    root, work = _role(Path(root)), _role(Path(work))
    source = root / journal.SPARSE_JOURNAL
    candidate = Path(staged["candidate"])
    incoming = work / "retained-original-signals.jsonl"
    intent = work / INTENT
    if (root in work.parents or work in root.parents or root == work or work.stat().st_mode & 0o077
            or root.stat().st_dev != work.stat().st_dev or any(work.iterdir())
            or journal.managed(source) or staged.get("candidate_delta_readback") is not True
            or Path(staged["source_prefix_readback"]["source"]) != source
            or _member(source) != tuple(staged["source_generation"])):
        raise ValueError("signal tiering needs a private separate work directory and the exact unmodified raw file")
    proof_dir = _role(Path(restored["backup"]))
    archive, manifest = proof_dir / "original.zip", proof_dir / "manifest.json"
    if (restored.get("state") != "independent_current_signal_member_restored_not_promoted"
            or restored.get("independent_restore_verified") is not True
            or restored.get("scoped_to_signal_member") is not True
            or tuple(restored.get("archive_generation") or ()) != _member(archive)
            or tuple(restored.get("manifest_generation") or ()) != _member(manifest)
            or archive.stat().st_dev == source.stat().st_dev
            or restored.get("logical_bytes") != staged.get("logical_bytes")
            or restored.get("head_sha256") != staged.get("head_sha256")):
        raise ValueError("signal tiering needs the independently restored exact archive")
    manifest_data = json.loads(manifest.read_bytes())
    signal_member = manifest_data["files"][journal.SPARSE_JOURNAL]
    if (manifest_data.get("independent_archive_readback") is not True
            or manifest_data.get("archive_sha256") != restored.get("archive_sha256")
            or signal_member.get("sha256") != restored.get("logical_sha256")
            or not isinstance(signal_member.get("sha256"), str) or len(signal_member["sha256"]) != 64):
        raise ValueError("independent archive manifest does not match the backup proof")
    accepted = journal.JournalSnapshot(candidate)
    if (list(accepted.generation) != staged["candidate_generation"]
            or _member(candidate) != accepted.generation or accepted.size != source.stat().st_size
            or accepted.head["sha256"] != staged["head_sha256"]
            or accepted.sealed_prefix_bytes != accepted.size or candidate.stat().st_blocks):
        raise ValueError("source/destination candidate must bind a completely closed logical prefix")
    if len({_mount_id(path) for path in (source, work, candidate.parent / journal.DIRECTORY)}) != 1:
        raise ValueError("signal candidates must use the same mount, not only the same device")

    # Import verified immutable nodes/chunks, never a mutable projection.
    # The existing stores may already share a member: keep its accepted inode.
    (root / journal.DIRECTORY).mkdir(mode=0o700, exist_ok=True)
    (root / journal.HEADS).mkdir(mode=0o700, exist_ok=True)
    with journal._objects(candidate.parent) as original, journal._objects(root) as destination:
        members = {(digest, ".json") for digest in accepted.ancestors} | {
            (chunk["sha256"], ".zst") for chunk in accepted.chunks}
        for digest, suffix in sorted(members):
            name = digest + suffix
            info = os.stat(name, dir_fd=original, follow_symlinks=False)
            maximum = journal.MAX_HEAD_BYTES if suffix == ".json" else journal.MAX_ENCODED_CHUNK_BYTES
            if not stat.S_ISREG(info.st_mode) or info.st_mode & 0o222 or not 0 < info.st_size <= maximum:
                raise ValueError("signal closure contains a mutable, redirected or oversized object")
            reference = {"sha256": digest, "size_bytes": info.st_size}
            journal._read_object(original, reference, cache=False, suffix=suffix)
            try:
                os.link(name, name, src_dir_fd=original, dst_dir_fd=destination, follow_symlinks=False)
            except FileExistsError:
                journal._read_object(destination, reference, cache=False, suffix=suffix)
            else:
                linked = os.stat(name, dir_fd=destination, follow_symlinks=False)
                if journal._generation(linked)[:4] != journal._generation(info)[:4]:
                    raise OSError("archive member changed during link")
            final = os.stat(name, dir_fd=destination, follow_symlinks=False)
            if not stat.S_ISREG(final.st_mode) or final.st_mode & 0o222:
                raise ValueError("target immutable signal object is writable or redirected")
        os.fsync(destination)
    fd = os.open(incoming, os.O_CREAT | os.O_EXCL | os.O_WRONLY | os.O_NOFOLLOW, 0o600)
    try:
        os.ftruncate(fd, accepted.size)
        os.fsync(fd)
        if os.fstat(fd).st_blocks:
            raise OSError("detached signal projection allocates the sealed prefix")
    finally:
        os.close(fd)
    if journal._pointer(candidate) != accepted.pointer or _member(source) != tuple(staged["source_generation"]):
        raise OSError("original signal generation changed while preparing its detached projection")
    result = {"contract": CONTRACT, "state": "prepared_not_installed", "signals": str(source), "incoming": str(incoming),
              "source_generation": list(_member(source)), "incoming_generation": list(_member(incoming)),
              "source_allocated_bytes": source.stat().st_blocks * 512, "head": accepted.head,
              "sealed_prefix_bytes": accepted.size, "archive": str(archive), "manifest": str(manifest),
              "archive_generation": list(_member(archive)), "manifest_generation": list(_member(manifest)),
              "logical_sha256": restored["logical_sha256"], "closed_object_count": len(members)}
    _check_backup(result)
    atomic_write_json(intent, result, durable=True)
    return result


def _check_backup(receipt: dict) -> None:
    for key in ("archive", "manifest"):
        if _member(Path(receipt[key])) != tuple(receipt[key + "_generation"]):
            raise OSError("independent backup changed after validation")


def _plan(work: Path) -> tuple[Path, dict, Path, Path]:
    intent = _role(Path(work)) / INTENT
    _member(intent)
    receipt = json.loads(intent.read_bytes())
    source, incoming = Path(receipt["signals"]), Path(receipt["incoming"])
    if (receipt.get("contract") != CONTRACT or incoming != intent.with_name("retained-original-signals.jsonl")
            or source.name != journal.SPARSE_JOURNAL or source == incoming):
        raise ValueError("cutover intent escaped its signal projection scope")
    return intent, receipt, source, incoming


def _same_inode_and_bytes(path: Path, wanted) -> bool:
    # renameat2 changes ctime, not device, inode, size or mtime.
    return _member(path)[:4] == tuple(wanted)[:4]


def install_stopped(work: Path) -> dict:
    """Exchange proven bytes under the caller's stopped-writer lease."""
    from scripts.promote_tw_day_trade_replay import _exchange_directories

    intent, record, source, incoming = _plan(work)
    marker = journal._head_path(source).with_suffix(".enrolled")
    _check_backup(record)
    if (record["state"] != "prepared_not_installed" or journal.managed(source)
            or list(_member(source)) != record["source_generation"]
            or list(_member(incoming)) != record["incoming_generation"] or incoming.stat().st_blocks
            or _mount_id(source) != _mount_id(incoming)):
        raise OSError("refuse cutover: exact prepared raw or sparse projection no longer matches")
    record["state"] = "install_pending"
    atomic_write_json(intent, record, durable=True)
    # Fail closed before the inode changes: no reader may read holes as raw
    # legacy bytes, including after a process crash before pointer publication.
    atomic_write_json(marker, {"contract": journal.CONTRACT, "journal": source.name}, durable=True)
    _exchange_directories(source, incoming)
    journal._sync_directory(source.parent)
    journal._sync_directory(incoming.parent)
    if (not _same_inode_and_bytes(incoming, record["source_generation"])
            or not _same_inode_and_bytes(source, record["incoming_generation"])):
        raise OSError("unexpected signal inode during exchange; leave fail-closed marker for recovery")
    pointer = {"contract": journal.CONTRACT, "journal": source.name, "head": record["head"],
               "source_generation": list(_member(source)), "sealed_prefix_bytes": record["sealed_prefix_bytes"]}
    journal._write_projection_head(source, pointer)
    with journal.open_paper_journal_range(source, minimum_offset=record["sealed_prefix_bytes"] - 1) as reader:
        if reader.read(1) != b"\n":
            raise OSError("cutover did not preserve the final original record delimiter")
    _check_backup(record)
    record.update(state="installed_waiting_native_acceptance", installed_generation=pointer["source_generation"],
                  retained_generation=list(_member(incoming)))
    atomic_write_json(intent, record, durable=True)
    return record


def rollback_stopped(work: Path) -> dict:
    """Recover an interrupted transaction before the new signal log advanced."""
    from scripts.promote_tw_day_trade_replay import _exchange_directories

    intent, record, source, incoming = _plan(work)
    if record["state"] not in {"install_pending", "installed_waiting_native_acceptance", "rollback_pending"}:
        raise ValueError("no unaccepted signal tiering transaction to roll back")
    head = journal._head_path(source)
    marker = head.with_suffix(".enrolled")
    if (head.exists() and journal._pointer(source)["head"] != record["head"]) or journal._intent_path(source).exists():
        raise OSError("new signal history already advanced; rollback must not erase it")
    original, sparse = record["source_generation"], record["incoming_generation"]
    record["state"] = "rollback_pending"
    atomic_write_json(intent, record, durable=True)
    if _same_inode_and_bytes(source, sparse) and _same_inode_and_bytes(incoming, original):
        _exchange_directories(source, incoming)
        journal._sync_directory(source.parent)
        journal._sync_directory(incoming.parent)
    if not _same_inode_and_bytes(source, original) or not _same_inode_and_bytes(incoming, sparse):
        raise OSError("failed layout interlock; retain both original inodes")
    # Keep the fail-closed enrollment marker until the prior raw inode is back.
    for member in (head, marker):
        if member.exists():
            _member(member)
            member.unlink()
    journal._sync_directory(marker.parent)
    record.update(state="rolled_back_before_new_append", restored_raw_generation=list(_member(source)))
    atomic_write_json(intent, record, durable=True)
    return record
