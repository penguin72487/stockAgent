"""Audit a restored set of service versions against independent role pins.

Run with a trusted toolset and only a read-only restored tree at --workspace.
Supply SHA-256 of each configured drop-in from a separate approved observation.
The report covers frozen code and immediate parents, never live inputs or
service readiness. No restored program is imported.
"""

from __future__ import annotations

import argparse
import json
from pathlib import Path
import sys

if __name__ == "__main__":
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from scripts import plan_restored_public_release as public
from scripts.verify_release_capsule import _Once, _Parser, _root
from stockagent.data_sync import release_capsule_verify as wire
from stockagent.data_sync.release_capsule_store import CapsulePin, CapsuleStore
from stockagent.live import service_code_release as owner
from stockagent.live import service_release_readback as reader

_ROLES = ("public", "engine", "discord")


def _require(ok):
    if not ok:
        raise ValueError("incomplete service role proof")


def _document(base, rid, proofs):
    _require(rid in proofs and wire._RELEASE.fullmatch(rid))
    path = base / rid / "release.json"
    _require(path.resolve(strict=True) == path and reader._readonly(path))
    data, mode = owner._read_source_bytes(path)
    pin = proofs[rid]
    _require(not mode & 0o222 and wire._sha(data) == pin["receipt_sha256"])
    doc = wire._document(data)
    _require(doc["code"]["source_sha256"] == pin["source_sha256"])
    return doc


def _drop_in(workspace, rid, role):
    path = workspace / reader._BASE / rid / "release.json"
    rendered = owner.render_drop_in(path, workspace, role=role)
    if role != "public":
        live = workspace / owner.SERVICE_DIR
        original = Path("/proc/1/root") / live.relative_to("/")
        expected = [
            (path.parent / "source" / name, workspace / name, True)
            for name in (*owner.CODE_DIRS, owner.SERVICE_DIR)
        ] + [
            (original / name, live / name, readonly)
            for name, _, readonly in owner.LIVE_INPUTS
        ]
        _require(owner.mount_bindings(path, workspace, role=role) == expected)
        _require(
            [s for s in rendered.splitlines() if s and not s.startswith("#")]
            == [
                "[Service]",
                "PrivateMounts=yes",
                'Environment="PYTHONDONTWRITEBYTECODE=1"',
                f'Environment="{owner.ENVIRONMENT}={path}"',
                *[
                    f"{'BindReadOnlyPaths' if ro else 'BindPaths'}={a}:{b}"
                    for a, b, ro in expected
                ],
            ]
        )
    return wire._sha(rendered.encode())


def _private_pair(role, old, new):
    required = {owner.ENTRYPOINT}
    if role == "engine":
        required.update(owner.ENGINE_CODE_FILES)
    files = new["code"]["files"]
    prior = old["code"]["files"]
    change = new["source_overlay"]
    allowed = change["included_sources"]
    _require(
        change["contract"] == "verified_base_explicit_source_overlay_v1"
        and change["base_source_sha256"] == old["code"]["source_sha256"]
        and change["unselected_workspace_changes_promoted"] is False
        and type(allowed) is list
        and all(isinstance(n, str) for n in allowed)
        and sorted(set(allowed)) == allowed
        and required <= prior.keys() <= files.keys()
        and set(allowed) <= files.keys()
    )
    changed = sorted(k for k, h in files.items() if prior.get(k) != h)
    _require(set(changed) <= set(allowed))
    for name in files:
        for reserved, _, _ in owner.LIVE_INPUTS:
            prefix = f"{owner.SERVICE_DIR}/{reserved}"
            _require(name != prefix and not name.startswith(prefix + "/"))
    return dict(
        selected=len(allowed),
        changed=len(changed),
        changed_names_sha256=wire._sha(wire._encode({"members": changed})),
    )


def _audit(workspace, controls, report):
    proofs = report["owner_proofs"]
    _require(all(wire._RELEASE.fullmatch(k) for k in proofs))
    base = workspace / reader._BASE
    pairs = {}
    protected = set()
    edges = {}
    for role in _ROLES:
        matches = [
            rid for rid in proofs if _drop_in(workspace, rid, role) == controls[role]
        ]
        _require(len(matches) == 1)
        current = matches[0]
        new = _document(base, current, proofs)
        link = new["source_overlay"]
        # The receipt's string is never opened. Look up an exact path among
        # the members of the already pinned request.
        parents = [
            rid
            for rid in proofs
            if str(base / rid / "release.json") == link["base_receipt"]
        ]
        _require(len(parents) == 1 and parents[0] != current)
        previous = parents[0]
        old = _document(base, previous, proofs)
        _require(
            old.get("source_overlay", {}).get("base_receipt")
            not in {str(base / rid / "release.json") for rid in (previous, current)}
        )
        edges[current] = previous
        if role == "public":
            transition = public._plan(workspace, previous, current, report)
            lineage = transition["plan"]["lineage"]
        else:
            lineage = _private_pair(role, old, new)
        pairs[role] = dict(
            current=current,
            parent=previous,
            lineage=lineage,
            current_drop_in_sha256=controls[role],
            parent_drop_in_sha256=_drop_in(workspace, previous, role),
        )
        protected.update((current, previous))
    _require(protected == proofs.keys())
    for role, pair in pairs.items():
        for position in ("current", "parent"):
            _require(
                _drop_in(workspace, pair[position], role)
                == pair[position + "_drop_in_sha256"]
            )
    for node in edges:
        seen = set()
        while node in edges:
            _require(node not in seen)
            seen.add(node)
            node = edges[node]
    manifest = dict(
        schema=1,
        scope="offline_service_role_pairs",
        roles=pairs,
        public_plan_sha256=transition["plan_sha256"],
        readback_sha256=transition["plan"]["readback_sha256"],
        protected_releases=sorted(protected | report["ui_receipts"].keys()),
        service_activated=False,
        live_inputs_verified=False,
        deployment_authorized=False,
        retirement_authorized=False,
    )
    return dict(
        manifest=manifest,
        manifest_sha256=wire._sha(wire._encode(manifest)),
        transition=transition,
    )


def check_roles(store, *, pin, request_sha256, workspace, controls):
    """Do a single native readback and reject changes through the final decision."""
    _require(
        type(controls) is dict
        and controls.keys() == set(_ROLES)
        and all(wire._digest(v) for v in controls.values())
        and len(set(controls.values())) == len(_ROLES)
    )
    snapshot = controls.copy()
    with reader._validated_readback(
        store, pin=pin, request_sha256=request_sha256, workspace=workspace
    ) as report:
        result = _audit(workspace, snapshot, report)
    _require(snapshot == controls)
    return result


def main(argv=None):
    parser = _Parser(
        description=__doc__, allow_abbrev=False, argument_default=argparse.SUPPRESS
    )
    for name in ("workspace", "objects", "receipts"):
        parser.add_argument("--" + name, action=_Once, required=True, type=_root)
    for name in ("request", "raw", "receipt", *_ROLES):
        parser.add_argument("--" + name + "-sha256", action=_Once, required=True)
    try:
        args = parser.parse_args(argv)
        result = check_roles(
            CapsuleStore(args.objects, args.receipts),
            pin=CapsulePin(args.raw_sha256, args.receipt_sha256),
            workspace=args.workspace,
            request_sha256=args.request_sha256,
            controls={r: getattr(args, r + "_sha256") for r in _ROLES},
        )
    except Exception:
        print("Offline service role check rejected.", file=sys.stderr)
        return 2
    print(json.dumps(result, sort_keys=True, separators=(",", ":")))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
