"""Plan a reversible public-reader transition in an isolated offline restore.

Use Python -I -S -B with a trusted toolset, a read-only workspace containing
only the restored release tree and two read-only capsule store mounts. The
operator chooses the exact parent and child. No production drop-in, service
manager, Git ref, credentials or remote endpoints are accessed.
"""

from __future__ import annotations

import argparse
import json
from pathlib import Path
import sys

if __name__ == "__main__":
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from scripts.verify_release_capsule import _Once, _Parser, _root
from stockagent.data_sync import release_capsule_verify as wire
from stockagent.data_sync.release_capsule_store import CapsulePin, CapsuleStore
from stockagent.live import service_code_release as owner
from stockagent.live import service_release_readback as reader


def _require(ok):
    if not ok:
        raise ValueError("not a verified reversible public pair")


def _endpoint(workspace, rid, report):
    pin = report["owner_proofs"][rid]
    receipt = workspace / reader._BASE / rid / "release.json"
    _require(receipt.resolve(strict=True) == receipt and reader._readonly(receipt))
    body, mode = owner._read_source_bytes(receipt)
    _require(not mode & 0o222 and wire._sha(body) == pin["receipt_sha256"])
    doc = wire._document(body)
    ui = doc.get("public_ui")
    _require(
        isinstance(ui, dict)
        and ui.get("owner") == pin["ui_owner"]
        and ui["owner"] in report["ui_receipts"]
        and ui.get("sha256") == pin["ui_sha256"]
        and owner.PUBLIC_ENTRYPOINT in doc["code"]["files"]
    )
    binds = owner.mount_bindings(receipt, workspace, role="public")
    _require(
        binds
        == [
            (receipt.parent / "source" / p, workspace / p, True)
            for p in owner.CODE_DIRS
        ]
    )
    rendered = owner.render_drop_in(receipt, workspace, role="public")
    _require(
        [s for s in rendered.splitlines() if s and not s.startswith("#")]
        == [
            "[Service]",
            "PrivateMounts=yes",
            'Environment="PYTHONDONTWRITEBYTECODE=1"',
            f'Environment="{owner.ENVIRONMENT}={receipt}"',
            'Environment="STOCKAGENT_PUBLIC_PINNED_SOURCE=1"',
            *[f"BindReadOnlyPaths={a}:{b}" for a, b, _ in binds],
        ]
    )
    return (
        receipt,
        doc,
        dict(
            release=rid,
            receipt_sha256=pin["receipt_sha256"],
            source_sha256=pin["source_sha256"],
            zip_sha256=pin["zip_sha256"],
            ui_owner=pin["ui_owner"],
            ui_sha256=pin["ui_sha256"],
            ui_receipt_sha256=report["ui_receipts"][ui["owner"]],
            drop_in_sha256=wire._sha(rendered.encode()),
        ),
    )


def _check_lineage(a, b, old, new):
    # A matching pathname alone cannot prove a reviewed overlay. Recompute
    # its actual edit set against the same, independently verified package.
    link = new.get("source_overlay")
    _require(isinstance(link, dict))
    selected = link.get("included_sources")
    prior = old["code"]["files"]
    current = new["code"]["files"]
    _require(
        link.get("contract") == "verified_base_explicit_source_overlay_v1"
        and link.get("base_receipt") == str(a)
        and link.get("base_source_sha256") == old["code"]["source_sha256"]
        and link.get("unselected_workspace_changes_promoted") is False
        and isinstance(selected, list)
        and all(isinstance(x, str) for x in selected)
        and selected == sorted(set(selected))
        and set(selected) <= current.keys()
        and prior.keys() <= current.keys()
    )
    ancestor = old.get("source_overlay", {})
    _require(
        isinstance(ancestor, dict)
        and ancestor.get("base_receipt") not in {str(a), str(b)}
    )
    changed = sorted(k for k in current if current[k] != prior.get(k))
    _require(set(changed) <= set(selected))
    return dict(
        selected=len(selected),
        changed=len(changed),
        changed_names_sha256=wire._sha(wire._encode({"members": changed})),
        ui_changed=new["public_ui"]["sha256"] != old["public_ui"]["sha256"],
    )


def plan_transition(store, *, pin, request_sha256, workspace, parent, child):
    """Validate one complete capsule once, then bind both directions to it."""
    _require(
        all(isinstance(v, str) and wire._RELEASE.fullmatch(v) for v in (parent, child))
        and parent != child
    )
    with reader._validated_readback(
        store, pin=pin, request_sha256=request_sha256, workspace=workspace
    ) as report:
        result = _plan(workspace, parent, child, report)
    return result


def _plan(workspace, parent, child, report):
    _require(parent in report["owner_proofs"] and child in report["owner_proofs"])
    a, old, before = _endpoint(workspace, parent, report)
    b, new, after = _endpoint(workspace, child, report)
    owner._public_transition(a, b)
    owner._public_transition(b, a, rollback_from=b)
    lineage = _check_lineage(a, b, old, new)
    _require(_endpoint(workspace, parent, report) == (a, old, before))
    _require(_endpoint(workspace, child, report) == (b, new, after))
    plan = dict(
        schema=1,
        scope="offline_public_transition",
        role="public",
        parent=before,
        child=after,
        lineage=lineage,
        steps=[parent, child, parent],
        readback_sha256=wire._sha(wire._encode(report)),
        protected_releases=sorted(
            {parent, child, before["ui_owner"], after["ui_owner"]}
        ),
        service_activated=False,
        deployment_authorized=False,
        retirement_authorized=False,
    )
    return dict(plan=plan, plan_sha256=wire._sha(wire._encode(plan)), readback=report)


def main(argv=None):
    parser = _Parser(
        description=__doc__, allow_abbrev=False, argument_default=argparse.SUPPRESS
    )
    for name in ("workspace", "objects", "receipts"):
        parser.add_argument("--" + name, action=_Once, required=True, type=_root)
    for name in ("parent", "child", "request-sha256", "raw-sha256", "receipt-sha256"):
        parser.add_argument("--" + name, action=_Once, required=True)
    try:
        args = parser.parse_args(argv)
        result = plan_transition(
            CapsuleStore(args.objects, args.receipts),
            pin=CapsulePin(args.raw_sha256, args.receipt_sha256),
            request_sha256=args.request_sha256,
            workspace=args.workspace,
            parent=args.parent,
            child=args.child,
        )
    except Exception:
        print("Offline public transition rejected.", file=sys.stderr)
        return 2
    print(json.dumps(result, sort_keys=True, separators=(",", ":")))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
