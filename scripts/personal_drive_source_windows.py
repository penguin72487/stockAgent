"""Inventory the enrolled Windows source or reattach verified streams to a restored working file."""

import base64
import ctypes
import hashlib
import json
import os
from pathlib import Path
import re
import sqlite3
import stat
import sys


ROOT = Path("D:/googlesync")
REDIRECTED = 0x400 | 0x1000 | 0x4000 | 0x40000 | 0x400000
TICKS_AT_UNIX_EPOCH = 621355968000000000


def readonly(path):
    return sqlite3.connect(path.as_uri() + "?mode=ro", uri=True, timeout=4)


def matching_streamed_folders(conn, folder_id):
    """Match the enrolled ID through either DriveFS identity in one read snapshot."""
    # Both lookups start with an indexed exact ID. The second branch excludes
    # rows already counted through items.id, including when both IDs coincide.
    return conn.execute("""
        SELECT count(*) FROM (
            SELECT i.stable_id FROM items i LEFT JOIN stable_ids s USING(stable_id)
            WHERE i.id=:folder AND i.local_title='googlesync' AND i.is_folder=1
              AND i.trashed=0 AND i.is_owner=1
            UNION ALL
            SELECT i.stable_id FROM stable_ids s CROSS JOIN items i USING(stable_id)
            WHERE s.cloud_id=:folder AND i.id IS NOT :folder AND i.local_title='googlesync'
              AND i.is_folder=1 AND i.trashed=0 AND i.is_owner=1
        )
    """, {"folder":folder_id}).fetchone()[0]


def inspect_source(folder_id):
    drivefs = Path(os.environ["LOCALAPPDATA"]) / "Google" / "DriveFS"
    matches = 0
    mirror_count = 0
    for metadata in drivefs.glob("*/metadata_sqlite_db"):
        with readonly(metadata) as conn:
            matches += matching_streamed_folders(conn, folder_id)
        with readonly(metadata.parent / "mirror_sqlite.db") as conn:
            mirror_count += conn.execute("SELECT count(*) FROM root_config").fetchone()[
                0
            ]
    with readonly(drivefs / "root_preference_sqlite.db") as conn:
        mirror_count += conn.execute("SELECT count(*) FROM roots").fetchone()[0]
    if (
        not Path("G:/My Drive/googlesync").is_dir()
        or matches != 1
    ):
        raise ValueError(
            "the Windows streamed account has not observed the enrolled folder ID"
        )
    # This computer was enrolled in streaming mode, without a mirrored local
    # folder. A later configuration change requires fresh path reconciliation.
    if mirror_count:
        raise ValueError("Google Drive local mirror configuration changed")
    st = ROOT.lstat()
    if not stat.S_ISDIR(st.st_mode) or st.st_file_attributes & REDIRECTED:
        raise ValueError("the source root is not an ordinary local NTFS directory")
    serial = ctypes.c_uint32()
    if not ctypes.windll.kernel32.GetVolumeInformationW(
        "D:\\", None, 0, ctypes.byref(serial), None, None, None, 0
    ):
        raise OSError("D volume identity unavailable")
    if st.st_dev & 0xFFFFFFFF != serial.value:
        raise ValueError("D volume generations disagree")
    return {
        "root_id": f"{serial.value:08x}:{st.st_ino:016x}",
        "volume_serial": f"{serial.value:08x}",
    }


def inventory(anchor):
    files, directories, held = [], [], []
    stack = [ROOT]
    while stack:
        directory = stack.pop()
        with os.scandir(directory) as entries:
            for entry in entries:
                path = Path(entry.path)
                relative = path.relative_to(ROOT).as_posix()
                try:
                    info = entry.stat(follow_symlinks=False)
                    if info.st_file_attributes & REDIRECTED:
                        held.append([relative, "special_attributes", info.st_size])
                    elif stat.S_ISDIR(info.st_mode):
                        directories.append(relative)
                        stack.append(path)
                    elif stat.S_ISREG(info.st_mode):
                        # DirEntry's cached Windows attributes omit the NTFS
                        # file index/link count. A real lstat binds the generation.
                        info = path.lstat()
                        if (
                            not stat.S_ISREG(info.st_mode)
                            or info.st_nlink != 1
                            or not info.st_ino
                            or info.st_file_attributes & REDIRECTED
                            or f"{info.st_dev & 0xFFFFFFFF:08x}"
                            != anchor["volume_serial"]
                        ):
                            held.append([relative, "special_identity", info.st_size])
                            continue
                        files.append(
                            [
                                relative,
                                info.st_size,
                                TICKS_AT_UNIX_EPOCH + info.st_mtime_ns // 100,
                                f"{anchor['volume_serial']}:{info.st_ino:016x}",
                            ]
                        )
                    else:
                        held.append([relative, "special_type", info.st_size])
                except OSError:
                    held.append([relative, "cannot_stat", 0])
    return {"anchor": anchor, "files": files, "directories": directories, "held": held}


def restore_streams(file, companion):
    """Restore named streams on an explicitly supplied, byte-identical working copy."""
    match = re.fullmatch(r"([\w-]+)\.([0-9a-f]{64})\.json", companion.name)
    if not match or companion.stat().st_size > 2 * 1024**2:
        raise ValueError("invalid stream companion name or size")
    raw = companion.read_bytes()
    value = json.loads(raw)
    if (
        hashlib.sha256(raw).hexdigest() != match[2]
        or value["contract"] != "stockagent.personal_googlesync_offload.v1.ntfs-streams"
        or value["file_id"] != match[1]
    ):
        raise ValueError("companion identity or bytes differ")
    file = file.absolute()
    initial = file.lstat()
    if (
        not stat.S_ISREG(initial.st_mode)
        or initial.st_nlink != 1
        or file.resolve(strict=True) != file
        or initial.st_size != value["file_bytes"]
        or getattr(initial, "st_file_attributes", 0) & REDIRECTED
    ):
        raise ValueError("expected a regular working copy")
    with file.open("rb") as main:
        sha = hashlib.file_digest(main, "sha256").hexdigest()
        if sha != value["file_sha256"]:
            raise ValueError("working copy SHA-256 differs from the enrolled file")
        planned = {}
        names = set()
        for stream in value["streams"]:
            name = stream["name"]
            if (
                not isinstance(name, str)
                or not name
                or re.search(r"[\x00-\x1f:\\/]", name)
                or name.casefold() in names
            ):
                raise ValueError("invalid named stream")
            names.add(name.casefold())
            data = base64.b64decode(stream["data"], validate=True)
            if len(data) != stream["size"]:
                raise ValueError("named stream length differs")
            stream_path = Path(str(file) + ":" + name)
            try:
                prior = stream_path.read_bytes()
            except FileNotFoundError:
                planned[stream_path] = data
            else:
                if prior != data:
                    raise ValueError(
                        "working copy already has a different named stream"
                    )
        for path, data in planned.items():
            if not os.path.samestat(file.lstat(), initial):
                raise ValueError("working file changed during restore")
            with path.open("xb") as dest:
                dest.write(data)
                dest.flush()
                os.fsync(dest.fileno())
            if path.read_bytes() != data:
                raise ValueError("restored stream readback differs")
    return {
        "verified_main_file": True,
        "verified_named_streams": len(names),
        "new_named_streams": len(planned),
    }


if __name__ == "__main__" and len(sys.argv) == 4 and sys.argv[1] == "--restore-streams":
    if os.name != "nt":
        raise SystemExit("stream restoration requires a Windows NTFS working copy")
    print(json.dumps(restore_streams(Path(sys.argv[2]), Path(sys.argv[3]))))
elif __name__ == "__main__":
    anchor = inspect_source(sys.argv[2])
    value = inventory(anchor) if sys.argv[1] == "inventory" else anchor
    print(json.dumps(value, ensure_ascii=True, separators=(",", ":")))
