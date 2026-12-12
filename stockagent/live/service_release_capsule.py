"""Offline sender for authenticated, retained service releases on Linux.

SACPIN01/SACZIP01 and service layout v1 adapter. Only the named, read-only
inputs are eligible. Scratch must be separate and reserved for this request.
Keep both the returned hashes in separate custody. This does not attest a
remote restore, authorize retirement, or install or run a service.
"""

from __future__ import annotations

from dataclasses import dataclass, field
import fcntl
import hashlib
import io
import os
from pathlib import Path, PurePosixPath
import stat
import zipfile

from stockagent.data_sync import release_capsule_verify as receiver
from stockagent.data_sync.release_capsule import pack_capsule
from stockagent.data_sync.release_capsule_store import (
    CapsulePin,
    CapsuleStore,
    _binding,
    _directories,
    make_receipt,
)
from stockagent.live import service_code_release as owner
from stockagent.live import service_release_layout as layout

_MIB = 1024**2
_BASE = "artifacts/operations/service_code_releases"


def _check(ok: bool) -> None:
    if not ok:
        raise ValueError("invalid release request, sealed inputs or isolated scratch")


def _sha(body: bytes) -> str:
    return hashlib.sha256(body).hexdigest()


def _canonical(path: Path) -> None:
    _check(path.is_absolute() and path.resolve(strict=True) == path)


def _readonly(path: Path) -> bool:
    return bool(os.statvfs(path).f_flag & os.ST_RDONLY)


@dataclass
class _Inputs:
    """Remember generations, not the contents of previously checked versions."""

    observed: dict = field(default_factory=dict)

    def remember(self, path: Path, *, readonly: bool = True):
        st = path.lstat()
        _check(
            (st.st_uid, st.st_gid) == (os.geteuid(), os.getegid())
            and (not readonly or _readonly(path))
        )
        generation = layout._identity(st)
        _check(self.observed.setdefault(path, generation) == generation)
        return st

    def sealed(self, path: Path) -> None:
        _canonical(path)
        st = self.remember(path)
        _check(
            stat.S_ISDIR(st.st_mode)
            and stat.S_IMODE(st.st_mode) == 0o555
            and not os.listxattr(path, follow_symlinks=False)
        )

    def read(
        self, path: Path, limit: int, *, request: bool = False, asset: bool = False
    ) -> bytes:
        _canonical(path)
        st = self.remember(path, readonly=not request)
        allowed = (0o400, 0o444) if request else ((0o444, 0o555) if asset else (0o444,))
        _check(
            stat.S_ISREG(st.st_mode)
            and stat.S_IMODE(st.st_mode) in allowed
            and st.st_nlink == 1
            and st.st_size <= limit
        )
        fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NOATIME | os.O_NONBLOCK)
        with os.fdopen(fd, "rb") as stream:
            _check(
                not os.listxattr(fd)
                and layout._identity(os.fstat(fd)) == self.observed[path]
            )
            body = stream.read(st.st_size + 1)
            _check(
                len(body) == st.st_size
                and layout._identity(os.fstat(fd)) == self.observed[path]
            )
        return body

    def verify(self) -> None:
        for path, generation in self.observed.items():
            _check(layout._identity(path.lstat()) == generation)

    def attributes(self, root: Path, nodes: dict) -> dict:
        # Reuse the source sidecar verifier for membership, bytes, permissions,
        # owner, hardlink counts, empty inputs, xattrs and nanosecond clocks.
        self.sealed(root)
        stamps = layout._timestamps(root, nodes)
        result = {}
        for name, (at, mt) in zip(
            nodes, layout._CLOCK.iter_unpack(stamps), strict=True
        ):
            node = nodes[name]
            info = self.remember(root / name)
            _check(
                (at, mt) == (info.st_atime_ns, info.st_mtime_ns)
                and node.mode == stat.S_IMODE(info.st_mode)
            )
            result[name] = [
                "dir" if node.body is None else "file",
                node.mode,
                info.st_uid,
                info.st_gid,
                info.st_nlink,
                mt,
                at,
                [],
            ]
        return result


def _request(data: bytes, expected: str) -> dict:
    _check(receiver._digest(expected) and _sha(data) == expected)
    request = receiver._document(data, canonical=True)
    _check(
        set(request) == {"schema", "releases", "ui_owners"}
        and type(request["schema"]) is int
        and request["schema"] == 1
    )
    for group in ("releases", "ui_owners"):
        rows = request[group]
        _check(
            isinstance(rows, dict)
            and len(rows) <= 16
            and all(
                receiver._RELEASE.fullmatch(key) and receiver._digest(v)
                for key, v in rows.items()
            )
        )
    releases, owners = request["releases"], request["ui_owners"]
    _check(
        1 <= len(releases)
        and len(owners) <= len(releases)
        and all(releases[k] == owners[k] for k in releases.keys() & owners.keys())
    )
    return request


def _receipt(inputs, base, rid, expected):
    inputs.sealed(base / rid)
    raw = inputs.read(base / rid / "release.json", 8 * _MIB)
    _check(_sha(raw) == expected)
    return raw, receiver._document(raw)


@dataclass
class _Outer:
    z: zipfile.ZipFile
    index: dict = field(default_factory=dict)
    expanded: int = 0

    def put(self, name: str, raw: bytes, *, stored: bool = False):
        self.expanded += len(raw)
        _check(
            name not in self.index
            and len(self.index) < 1024
            and self.expanded <= 512 * _MIB
            and len(raw) <= (160 if stored else 8) * _MIB
        )
        self.index[name] = _sha(raw)
        # A fixed DOS epoch is a container property, not the source's clocks.
        info = zipfile.ZipInfo(name, date_time=(1980, 1, 1, 0, 0, 0))
        info.create_system = 3
        info.external_attr = (stat.S_IFREG | 0o400) << 16
        self.z.writestr(
            info,
            raw,
            compress_type=zipfile.ZIP_STORED if stored else zipfile.ZIP_DEFLATED,
            compresslevel=6,
        )


def _assets(inputs, outer, root, uid, spec, expected):
    base = root / _BASE
    raw, doc = _receipt(inputs, base, uid, expected)
    _check(doc.get("public_ui") == spec and spec["owner"] == uid)
    # Old asset-only receipts may omit the namespace. If present, it must
    # round-trip through the receiver, including the JSON types of flags.
    if "service_namespace" in doc:
        _check(
            receiver._encode(doc["service_namespace"])
            == receiver._encode(owner.namespace_contract(root))
        )
    if "receipts/" + uid not in outer.index:
        outer.put("receipts/" + uid, raw)
    folder = base / uid / "public-ui"
    inputs.sealed(folder)
    files = spec["files"]
    _check(
        files.keys() == owner.public_asset_members()
        and receiver._files(files) == spec["sha256"]
    )
    nodes = {}
    for name in sorted(files):
        path = folder / name
        data = inputs.read(path, 2 * _MIB, asset=True)
        _check(_sha(data) == files[name])
        nodes[name] = layout._Node(data, stat.S_IMODE(path.lstat().st_mode))
        for parent in PurePosixPath(name).parents:
            nodes[str(parent)] = layout._Node(None, 0o555)
        outer.put("ui/" + uid + "/" + name, data)
    attrs = inputs.attributes(folder, dict(sorted(nodes.items())))
    outer.put("ui-attributes/" + uid, receiver._encode(attrs))
    _check(owner.verified_public_assets(root, spec) == folder)


def _version(inputs, outer, root, rid, request, owners):
    base = root / _BASE
    digest = request["releases"][rid]
    raw, doc = _receipt(inputs, base, rid, digest)
    _check(
        receiver._encode(doc["service_namespace"])
        == receiver._encode(owner.namespace_contract(root))
    )
    bundle = inputs.read(base / rid / "source.zip", 160 * _MIB)
    nodes = layout._inventory(raw, bundle, digest)
    _check(receiver._files(doc["code"]["files"]) == doc["code"]["source_sha256"])
    attrs = inputs.attributes(base / rid / "source", nodes)
    del nodes
    spec = doc.get("public_ui")
    uid = ui_hash = None
    if spec is not None:
        _check(isinstance(spec, dict) and set(spec) == {"owner", "files", "sha256"})
        uid, ui_hash = spec["owner"], spec["sha256"]
        _check(
            isinstance(uid, str)
            and uid in request["ui_owners"]
            and isinstance(spec["files"], dict)
            and spec["files"].keys() == owner.public_asset_members()
            and receiver._files(spec["files"]) == ui_hash
        )
        _check(owners.setdefault(uid, spec) == spec)
    outer.put("source/" + rid + ".zip", bundle, stored=True)
    outer.put("receipts/" + rid, raw)
    outer.put(
        "attributes/" + rid, receiver._encode(dict(receipt_sha256=digest, source=attrs))
    )
    return dict(
        release=rid,
        receipt_sha256=digest,
        zip_sha256=_sha(bundle),
        source_sha256=doc["code"]["source_sha256"],
        ui_owner=uid,
        ui_sha256=ui_hash,
    )


def _package(inputs, root, request):
    stream = io.BytesIO()
    owners = {}
    with zipfile.ZipFile(stream, "w", allowZip64=False) as archive:
        outer = _Outer(archive)
        pins = {
            rid: _version(inputs, outer, root, rid, request, owners)
            for rid in sorted(request["releases"])
        }
        _check(owners.keys() == request["ui_owners"].keys())
        for uid in sorted(owners):
            _assets(inputs, outer, root, uid, owners[uid], request["ui_owners"][uid])
        index = receiver._encode(outer.index)
        _check(len(index) <= _MIB)
        outer.put("index.json", index)
    # Only call the owner after all paths, live-input placeholders, dependency
    # names and file sizes have passed the bounded, no-follow preflight.
    inputs.verify()
    for rid, pin in pins.items():
        proof = owner.verify_frozen_source(root / _BASE / rid / "release.json", root)
        _check(
            proof["receipt_sha256"] == pin["receipt_sha256"]
            and proof["source_sha256"] == pin["source_sha256"]
            and proof["source_bundle_sha256"] == pin["zip_sha256"]
            and proof.get("public_ui_sha256") == pin["ui_sha256"]
        )
    data = stream.getvalue()
    meta = dict(sha256=_sha(data), bytes=len(data), index_sha256=_sha(index), pins=pins)
    # A malformed control or directory must fail before installing any object.
    receiver._inventory(receiver._View(iter((memoryview(data),)), len(data)), meta)
    return data, meta


def _check_scratch(store, root_fd, handles):
    _binding(store.objects.parent, root_fd)
    _check(set(os.listdir(root_fd)) == {"objects", "receipts"})
    for folder, fd in zip((store.objects, store.receipts), handles, strict=True):
        _binding(folder, fd)


def _install(store, inputs, blob, body, pin, *, root_fd, handles):
    names = (_sha(blob) + ".sac", pin.receipt_sha256 + ".pin")
    inputs.verify()
    _check_scratch(store, root_fd, handles)
    for fd, name in zip(handles, names, strict=True):
        _check(set(os.listdir(fd)) <= {name})
    store.install(blob, body, pin=pin)
    _check_scratch(store, root_fd, handles)
    report = receiver.verify_release_capsule(store, pin=pin)
    inputs.verify()
    _check_scratch(store, root_fd, handles)
    for fd, name in zip(handles, names, strict=True):
        _check(os.listdir(fd) == [name])
    return report


def pack_release_capsule(
    workspace_root: Path, request: Path, *, request_sha256: str, scratch_root: Path
) -> dict:
    """Build into pre-created private scratch/{objects,receipts} only.

    Retain the independently approved request. The original owner's legacy
    worker requires numeric uid/gid 0:0. An atime change is a new capture.
    Concurrent senders fail immediately with BlockingIOError. Retry the same
    request after the owner exits. Use separate scratch for another request.
    """
    for path in (workspace_root, request, scratch_root):
        _canonical(path)
    _check(
        not (
            workspace_root.is_relative_to(scratch_root)
            or scratch_root.is_relative_to(workspace_root)
            or request.is_relative_to(scratch_root)
            or request.is_relative_to(workspace_root)
        )
    )
    with _directories(scratch_root) as (fd,):
        # Each open file description owns its lock until _directories closes
        # it, including on exceptions. Never create a replaceable lock file.
        flags = fcntl.LOCK_EX | fcntl.LOCK_NB
        fcntl.flock(fd, flags)
        _binding(scratch_root, fd)
        _check(set(os.listdir(fd)) == {"objects", "receipts"})
        store = CapsuleStore(scratch_root / "objects", scratch_root / "receipts")
        with _directories(store.objects, store.receipts) as handles:
            # Different scratch roots may share a child through a bind mount.
            for child in handles:
                fcntl.flock(child, flags)
            _check_scratch(store, fd, handles)
            inputs = _Inputs()
            approved = _request(
                inputs.read(request, 8192, request=True), request_sha256
            )
            raw, meta = _package(inputs, workspace_root, approved)
            members = {
                "source/" + rid + ".zip": v["zip_sha256"]
                for rid, v in meta["pins"].items()
            }
            blob = pack_capsule(raw, expected_sha256=meta["sha256"], members=members)
            del raw
            body = make_receipt(
                blob,
                raw_sha256=meta["sha256"],
                raw_bytes=meta["bytes"],
                metadata=receiver._encode(meta),
            )
            pin = CapsulePin(meta["sha256"], _sha(body))
            result = _install(
                store, inputs, blob, body, pin, root_fd=fd, handles=handles
            )
            return dict(
                result,
                request_sha256=request_sha256,
                blob_sha256=_sha(blob),
                blob_bytes=len(blob),
                receipt_bytes=len(body),
            )
