"""Verify or privately materialize a service capsule without an outer ZIP file.

This is an offline step only. The owner still has to verify the resulting
read-only trees in its canonical namespace. Never import from the package.
No live mounts, pointers, service state or network operations are involved.
"""

from __future__ import annotations

from contextlib import ExitStack
from dataclasses import dataclass
import fcntl
import io
import os
from pathlib import Path, PurePosixPath
import stat
import tempfile

from stockagent.data_sync import release_capsule_store as storage
from stockagent.data_sync import release_capsule_verify as wire
from stockagent.data_sync.desync_snapshots import rename_without_overwrite
from stockagent.live import service_code_release as owner
from stockagent.live import service_release_layout as layout

# The wire format records clocks for source and UI nodes only. For the
# container files and version directories use a repeatable UTC ZIP epoch.
_CONTAINER_NS = 315532800 * 10**9
_DEFAULT_CLOCK = (_CONTAINER_NS, _CONTAINER_NS)
_MIB = 1024**2


def _require(condition: bool) -> None:
    if not condition:
        raise ValueError("invalid offline service tree, package or destination")


def _clocks(rows: dict, nodes: dict) -> dict:
    _require(isinstance(rows, dict) and rows.keys() == nodes.keys())
    links = {name: 2 for name, node in nodes.items() if node.body is None}
    for name in links:
        if name != ".":
            links[str(PurePosixPath(name).parent)] += 1
    clocks = {}
    for name, node in nodes.items():
        record = rows[name]
        _require(
            type(record) is list
            and len(record) == 8
            and all(type(v) is int for v in record[1:7])
        )
        kind, mode, uid, gid, count, mt, at, attrs = record
        _require(
            kind == ("dir" if node.body is None else "file")
            and mode == node.mode
            and (uid, gid) == (os.geteuid(), os.getegid())
            and count == links.get(name, 1)
            and -(1 << 63) <= mt < 1 << 63
            and -(1 << 63) <= at < 1 << 63
            and attrs == []
        )
        clocks[name] = at, mt
    return clocks


@dataclass
class _Tree:
    nodes: dict
    clocks: dict

    def add(self, prefix: str, nodes: dict, rows: dict) -> None:
        values = _clocks(rows, nodes)
        for name, node in nodes.items():
            key = str(PurePosixPath(prefix) / name)
            _require(key not in self.nodes)
            self.nodes[key] = node
            self.clocks[key] = values[name]

    def stamps(self) -> bytes:
        return b"".join(
            layout._CLOCK.pack(*self.clocks.get(name, _DEFAULT_CLOCK))
            for name in self.nodes
        )


class _Package:
    """All slices refer to authenticated, in-memory codec output, never live input."""

    def __init__(self, view: wire._View, meta: dict, workspace: Path):
        count = wire._inventory(view, meta)
        self.view = view
        self.directory = wire._directory(view)
        self.namespace = wire._encode(owner.namespace_contract(workspace))
        self.pins = meta["pins"]
        self.owners = {p["ui_owner"] for p in self.pins.values()} - {None}
        self.keys = sorted(self.pins.keys() | self.owners)
        _require(count == len(self.owners))

    def _read(self, name: str) -> bytes:
        entry = self.directory[name]
        if not name.startswith("source/"):
            return wire._member(self.view, entry)[1]
        # Source entries have already passed the contiguous ZIP_STORED check,
        # CRC, index and trusted digest. Limit the byte copy to one such ZIP.
        pos, info = entry
        self.view.seek(pos)
        with io.BytesIO() as buffer:
            for start in range(0, info.file_size, _MIB):
                buffer.write(self.view.read(min(_MIB, info.file_size - start)))
            _require(buffer.tell() == info.file_size)
            return buffer.getvalue()

    def _assets(self, tree: _Tree, rid: str, spec: dict) -> None:
        rows = wire._document(self._read("ui-attributes/" + rid), canonical=True)
        files = spec["files"]
        _require(
            spec["owner"] == rid
            and files.keys() == owner.public_asset_members()
            and len(rows) <= 512
        )
        nodes = {}
        for name, digest in files.items():
            data = self._read("ui/" + rid + "/" + name)
            row = rows.get(name)
            _require(
                isinstance(row, list)
                and len(row) == 8
                and row[1] in (0o444, 0o555)
                and len(data) <= 2 * _MIB
                and wire._sha(data) == digest
            )
            nodes[name] = layout._Node(data, row[1])
            for parent in PurePosixPath(name).parents:
                nodes[str(parent)] = layout._Node(None, 0o555)
        tree.add("public-ui", nodes, rows)

    def tree(self, rid: str, lifetime: ExitStack) -> _Tree:
        raw = self._read("receipts/" + rid)
        doc = wire._document(raw)
        if rid in self.pins or "service_namespace" in doc:
            _require(wire._encode(doc["service_namespace"]) == self.namespace)
        tree = _Tree(
            {".": layout._Node(None, 0o555), "release.json": layout._Node(raw, 0o444)},
            {},
        )
        if rid in self.pins:
            pin = self.pins[rid]
            bundle = self._read("source/" + rid + ".zip")
            nodes = layout._inventory(
                raw, bundle, pin["receipt_sha256"], lifetime=lifetime
            )
            side = wire._document(self._read("attributes/" + rid), canonical=True)
            _require(
                set(side) == {"receipt_sha256", "source"}
                and side["receipt_sha256"] == pin["receipt_sha256"]
            )
            tree.nodes["source.zip"] = layout._Node(bundle, 0o444)
            tree.add("source", nodes, side["source"])
        if rid in self.owners:
            self._assets(tree, rid, doc["public_ui"])
        tree.nodes = dict(sorted(tree.nodes.items()))
        return tree

    def preflight(self) -> dict:
        code = ui = files = dirs = logical = 0
        for rid in self.keys:
            with ExitStack() as lifetime:
                tree = self.tree(rid, lifetime)
                for name, node in tree.nodes.items():
                    if node.body is None:
                        dirs += 1
                        continue
                    if isinstance(node.body, layout._ZipBody):
                        node.body.read()  # CRC, size and SHA before creating any paths.
                    files += 1
                    logical += len(node.body)
                    if name.startswith("source/") and name not in _EMPTY_INPUTS:
                        code += 1
                    if name.startswith("public-ui/"):
                        ui += 1
                del tree
        return dict(
            releases=len(self.pins),
            code_files=code,
            ui_owners=len(self.owners),
            ui_files=ui,
            receipts=len(self.keys),
            files=files,
            directories=dirs + 1,
            logical_bytes=logical,
        )


_EMPTY_INPUTS = {
    f"source/{owner.SERVICE_DIR}/{name}"
    for name, kind, _ in owner.LIVE_INPUTS
    if kind == "file"
}


def _check_entries(entries) -> None:
    for entry in entries:
        entry.check()


def _check_root(path: Path, fd: int, package: _Package) -> None:
    st = os.fstat(fd)
    _require(
        os.path.samestat(path.lstat(), st)
        and stat.S_IMODE(st.st_mode) == 0o555
        and (st.st_uid, st.st_gid) == (os.geteuid(), os.getegid())
        and (st.st_atime_ns, st.st_mtime_ns) == _DEFAULT_CLOCK
        and st.st_nlink == len(package.keys) + 2
        and not os.listxattr(fd)
        and sorted(os.listdir(fd)) == package.keys
    )


def _visit(path: Path, package: _Package, *, workers: int, create: bool) -> dict:
    """Seal once and read every member back before publishing the directory."""
    fd = os.open(path, layout._DIRECTORY)
    try:
        _require(os.path.samestat(path.lstat(), os.fstat(fd)))
        if create:
            _require(not os.listdir(fd))
        else:
            _check_root(path, fd, package)
        observed = {}
        for rid in package.keys:
            with ExitStack() as lifetime:
                tree = package.tree(rid, lifetime)
                stamps = tree.stamps()
                root = path / rid
                if create:
                    os.mkdir(rid, 0o700, dir_fd=fd)
                    layout._write(root, tree.nodes, stamps, workers)
                names = {str(PurePosixPath(rid) / name) for name in tree.nodes}
                observed.update(
                    {name: layout._identity((path / name).lstat()) for name in names}
                )
                _require(layout._timestamps(root, tree.nodes) == stamps)
                del tree
        if create:
            layout._seal(fd, 0o555, _DEFAULT_CLOCK)
        _check_root(path, fd, package)
        return observed
    finally:
        os.close(fd)


def _publish(package, entries, destination: Path, fd: int, workers: int) -> str:
    fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
    final = destination / "releases"
    names = os.listdir(fd)
    _require(not names or names == [final.name])
    new = not names
    parent = Path(f"/proc/self/fd/{fd}")
    if new:
        # Failure leaves an unaccepted private directory for explicit inspection.
        # Never resume partial trees or overwrite a previous generation.
        path = Path(tempfile.mkdtemp(prefix=".pending-", dir=parent)).resolve(
            strict=True
        )
        _require(path.parent == destination)
    else:
        path = final
    info = path.lstat()
    _require(stat.S_ISDIR(info.st_mode) and path.resolve(strict=True) == path)
    observed = _visit(path, package, workers=workers, create=new)

    def same_tree(root):
        storage._binding(destination, fd)
        _require(os.listdir(fd) == [root.name] and os.path.samestat(info, root.lstat()))
        for name, prior in observed.items():
            _require(layout._identity((root / name).lstat()) == prior)
        directory = os.open(root.name, layout._DIRECTORY, dir_fd=fd)
        try:
            _require(os.path.samestat(info, os.fstat(directory)))
            _check_root(root, directory, package)
        finally:
            os.close(directory)
        _check_entries(entries)

    if new:
        same_tree(path)
        rename_without_overwrite(parent / path.name, parent / final.name)
    os.fsync(fd)
    # Reuse has no rename to guard. Run its single identity pass after fsync.
    same_tree(final)
    return "created" if new else "reused"


def restore_release_capsule(
    store: storage.CapsuleStore,
    *,
    pin: storage.CapsulePin,
    expected_workspace: Path,
    destination: Path | None = None,
    workers: int = 1,
) -> dict:
    """Check all code, UI, placeholders and metadata, optionally create releases/.

    The expected workspace is a trusted *name* and is never opened. Use a new
    isolated 0700 destination outside that workspace on the original numeric
    uid/gid. An exact existing tree is checked again, never replaced. After a
    crash or I/O error inspect any partial state and retry in new scratch.
    Expose only a read-only view to subsequent consumers to preserve atime.
    """
    _require(
        expected_workspace.is_absolute()
        and ".." not in expected_workspace.parts
        and expected_workspace.anchor == "/"
        and len(expected_workspace.parts) > 1
        and type(workers) is int
        and 1 <= workers <= 8
    )
    roots = [store.objects, store.receipts]
    if destination is not None:
        _require(
            not destination.is_relative_to(expected_workspace)
            and not expected_workspace.is_relative_to(destination)
        )
        roots.append(destination)
    with storage._directories(*roots) as handles:
        control, blocks, entries = store._open(handles[0], handles[1], pin)
        meta = wire._metadata(control.metadata, pin, control.raw_size)
        package = _Package(
            wire._View(blocks, control.raw_size), meta, expected_workspace
        )
        totals = package.preflight()
        _check_entries(entries)
        state = "checked"
        if destination is not None:
            state = _publish(package, entries, destination, handles[2], workers)
        _check_entries(entries)
    return dict(
        scope="offline_service_tree",
        tree=state,
        **totals,
        raw_sha256=pin.raw_sha256,
        receipt_sha256=pin.receipt_sha256,
        raw_bytes=control.raw_size,
        index_sha256=meta["index_sha256"],
        container_clock_ns=_CONTAINER_NS,
        service_activated=False,
    )
