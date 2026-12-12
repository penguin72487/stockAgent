#!/usr/bin/env python3
"""Observe registered TEJ listing tasks without performing provider requests."""
from __future__ import annotations

import argparse
from collections import Counter
from datetime import UTC, datetime, timedelta
import json
from pathlib import Path
import sqlite3
import time

from downloader.artifact_io import atomic_write_json, sha256_file
from downloader.tej_priority import retained_request
from scripts.audit_tw_futures_tej_listing_snapshots import TABLE_ID, audit


ROOT = Path(__file__).resolve().parents[1]


def membership_children(root: Path, db, parent: dict, definition: dict) -> tuple[list[dict], dict]:
    """Follow only the owner's exact, source-proven company partition.

    A superseded task is not completed data. Its replacement leaves must
    preserve every requested label, date and field exactly once. Validate the
    original unsent attempt and durable partition intent; never retry it here.
    """
    from downloader.tej_desktop_attempts import proved_unsent_prequery
    from downloader.tej_history import stable_id
    from downloader.tej_planning import COMPANY_MEMBERSHIP_CONTRACT, company_membership_failure

    proof = proved_unsent_prequery(root, db, parent, finished=True)
    membership = company_membership_failure(root, parent, proof)
    if membership is None:
        raise ValueError('superseded listing scope lacks exact native membership evidence')
    path = root/'selector_replanning'/(proof['attempt_id']+'-company-membership.json')
    digest = sha256_file(path)
    audit_doc = json.loads(path.read_bytes())
    expected_parent = {**audit_doc.get('original_task', {}), 'state': parent['state']}
    if (audit_doc.get('contract') != COMPANY_MEMBERSHIP_CONTRACT or expected_parent != parent
            or audit_doc.get('membership') != membership
            or audit_doc.get('prepared_request_sha256') != proof['prepared_request_sha256']
            or audit_doc.get('prequery_outcome_sha256') != proof['prequery_outcome_sha256']
            or audit_doc.get('provider_queries_sent') != 0
            or audit_doc.get('source_rows_adopted') is not False
            or audit_doc.get('original_attempt_preserved') is not True
            or audit_doc.get('retry_budget_reset') is not False
            or audit_doc.get('work_rows_before') != parent['expected_rows']
            or audit_doc.get('work_rows_after') != parent['expected_rows']):
        raise ValueError('listing replacement intent does not preserve the original scope')
    ids = audit_doc.get('replacement_task_ids')
    if not isinstance(ids, list) or len(ids) != 2 or len(set(ids)) != 2:
        raise ValueError('complete present/absent listing partition required')
    interface = (root/audit_doc['interface_readback_path']).resolve(strict=True)
    if not interface.is_relative_to((root/'raw').resolve()) or sha256_file(interface) != audit_doc['interface_readback_sha256']:
        raise ValueError('listing partition interface evidence changed')
    request = proof['request']
    absent = set(membership['absent_positions'])
    groups = {missing: [label for i,label in enumerate(request['company_labels']) if (i in absent)==missing]
              for missing in (False, True)}
    children, seen, absent_ids = [], set(), []
    for identifier in ids:
        row = db.execute('SELECT * FROM tasks WHERE task_id=?', (identifier,)).fetchone()
        if row is None:
            raise ValueError('listing partition child is missing')
        child = dict(row)
        actual = retained_request(child, definition)
        part = (actual or {}).get('company_membership_partition', {})
        missing = part.get('currently_absent')
        if type(missing) is not bool or missing in seen:
            raise ValueError('listing partition has duplicate or unknown child membership')
        expected = {**request, 'company_labels': groups[missing], 'company_membership_partition': {
            'contract': COMPANY_MEMBERSHIP_CONTRACT, 'parent_task_id': parent['task_id'],
            'membership_sha256': membership['sha256'], 'currently_absent': missing}}
        expected_rows = parent['expected_rows']//len(request['company_labels'])*len(groups[missing])
        if (not groups[missing] or actual != expected
                or child['table_id'] != parent['table_id'] or child['kind'] != 'download'
                or child['scope_contract'] != parent['scope_contract']
                or child['expected_rows'] != expected_rows or child['work_expected_rows'] != expected_rows
                or stable_id([parent['table_id'], expected]) != identifier):
            raise ValueError('listing partition child changed original axes or denominator')
        children.append(child)
        if missing:
            absent_ids.append(identifier)
        seen.add(missing)
    if sha256_file(path) != digest:
        raise ValueError('listing partition intent changed during readback')
    return children, {'parent_task_id': parent['task_id'], 'intent_path': str(path),
        'intent_sha256': digest, 'membership_sha256': membership['sha256'],
        'child_task_ids': ids, 'currently_absent_child_task_ids':absent_ids,
        'original_request_rows': parent['expected_rows']}


def available_sources_settled(status: dict) -> bool:
    """Recognize available completion, keeping native absent leaves unresolved.

    Only a source-proven membership child may remain pending. A transport
    failure, running request or unproven absence still waits for its owner.
    This never proves historical absence or completes the registered scope.
    """
    absent={identifier for proof in status['replacement_evidence']
            for identifier in proof['currently_absent_child_task_ids']}
    pending=[item for item in status['items'] if item['state']!='complete']
    return bool(pending) and all(item['state']=='pending'
        and item['task_id'] in absent and item['last_error_code']=='source_company_labels_absent_fragment'
        for item in pending)


def observe(root: Path, plan: dict, registration: dict) -> dict:
    requests, registered = plan.get("requests"), registration.get("tasks")
    if (not isinstance(requests, list) or not isinstance(registered, list)
            or len(requests) != len(registered) or not requests):
        raise ValueError("registered source plan is incomplete")
    ids = [item["task_id"] for item in registered]
    if len(ids) != len(set(ids)):
        raise ValueError("registered task ids are duplicated")
    with sqlite3.connect((root / "queue.sqlite3").resolve().as_uri() + "?mode=ro", uri=True, timeout=10) as db:
        db.row_factory = sqlite3.Row
        db.execute("BEGIN")
        definition = db.execute("SELECT * FROM tables WHERE table_id=?", (TABLE_ID,)).fetchone()
        if definition is None:
            raise ValueError("registered native table is missing")
        rows = db.execute("SELECT * FROM tasks WHERE task_id IN (" + ",".join("?" for _ in ids) + ")", ids).fetchall()
        found = {row["task_id"]: dict(row) for row in rows}
        if set(found) != set(ids):
            raise ValueError("registered native task is missing")
        status, replacements, roots = [], [], []

        def visit(row: dict, root_id: str, ancestors: tuple[str, ...] = ()) -> None:
            if row['task_id'] in ancestors or len(ancestors)>16:
                raise ValueError('cyclic or unbounded listing replacement chain')
            if row['state'] == 'superseded_company_membership_v1':
                children, proof = membership_children(root, db, row, dict(definition))
                replacements.append(proof)
                for child in children:
                    visit(child, root_id, (*ancestors, row['task_id']))
                return
            status.append({'task_id':row['task_id'], 'root_task_id':root_id, 'state':row['state'],
                'actual_rows':row['actual_rows'], 'receipt_path':row['receipt_path'],
                'last_error_code':row['last_error_code']})

        for item, record in zip(requests, registered, strict=True):
            row = found[record["task_id"]]
            actual = retained_request(row, dict(definition))
            expected = item["request"]
            if (row["table_id"] != TABLE_ID or item["table_id"] != TABLE_ID or actual is None
                    or any(actual.get(k) != expected.get(k) for k in
                           ("company_labels", "date_labels", "source_key_mode", "key_layout_contract", "frequency",
                            "fields", "catalog_fields"))):
                raise ValueError("native task scope differs from registered request")
            roots.append({'task_id':row['task_id'], 'state':row['state']})
            visit(row, row['task_id'])
        db.rollback()
    if len({x['task_id'] for x in status}) != len(status):
        raise ValueError('listing replacement leaves overlap registered scopes')
    return {"contract": "tw_futures_tej_first_listing_watch_v2",
            "observed_at_utc": datetime.now(UTC).isoformat(), "items": status,
            "state_counts": dict(Counter(item["state"] for item in status)),
            "root_state_counts": dict(Counter(item['state'] for item in roots)),
            "replacement_evidence": replacements,
            "provider_calls": 0, "training_admitted": False,
            "source_completion_requires_receipt_audit": True}


def main() -> int:
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--plan-dir", required=True, type=Path)
    p.add_argument("--plan", type=Path, help="Exact retained native plan; defaults to plan-dir/plan.json")
    p.add_argument("--registration", type=Path, help="Exact native receipt; defaults to plan-dir/registration.json")
    p.add_argument("--candidates", required=True, type=Path)
    p.add_argument("--candidate-report", required=True, type=Path)
    p.add_argument("--physical-lifetimes", type=Path)
    p.add_argument("--listing-output", type=Path)
    p.add_argument("--hours", type=float, default=168)
    p.add_argument("--poll-seconds", type=int, default=120)
    p.add_argument("--once", action="store_true")
    p.add_argument('--audit-available-sources',action='store_true',
                   help='Audit completed source receipts when only proven absent menu leaves remain; exit 75, never complete scope')
    args = p.parse_args()
    out = args.plan_dir.resolve(strict=True)
    if (not out.is_relative_to(ROOT / "artifacts/markets") or not out.is_dir()
            or not 0 < args.hours <= 168 or args.poll_seconds < 30):
        raise ValueError("bounded market-artifact observer required")
    paths = [(args.plan or out/"plan.json").resolve(strict=True),
             (args.registration or out/"registration.json").resolve(strict=True), args.candidates.resolve(strict=True),
             args.candidate_report.resolve(strict=True), Path(__file__).resolve(),
             ROOT / "scripts/audit_tw_futures_tej_listing_snapshots.py"]
    lifetimes = args.physical_lifetimes.resolve(strict=True) if args.physical_lifetimes else None
    listing_output = args.listing_output.absolute() if args.listing_output else None
    if lifetimes is not None:
        if listing_output is None or not lifetimes.is_relative_to(ROOT/'data_tw_index_futures'):
            raise ValueError('all-life readback requires retained futures lives and a new listing output')
        paths.append(lifetimes)
    if listing_output is not None and (listing_output.exists() or listing_output.is_symlink()
            or not listing_output.is_relative_to(ROOT/'data_tw_index_futures')):
        raise ValueError('new data_tw_index_futures listing output required')
    pins = {str(path): sha256_file(path) for path in paths}
    plan, registration = (json.loads(path.read_bytes()) for path in paths[:2])
    if registration.get("plan_sha256") != pins[str(paths[0])]:
        raise ValueError("registration no longer matches its plan")
    deadline = datetime.now(UTC) + timedelta(hours=args.hours)
    previous = None
    while True:
        if any(sha256_file(Path(path)) != digest for path, digest in pins.items()):
            raise ValueError("observer inputs or implementation changed")
        status = observe(ROOT / "data_tej", plan, registration)
        status.update(deadline_utc=deadline.isoformat(), input_sha256=pins)
        states = status["state_counts"]
        complete = all(item["state"] == "complete" for item in status["items"])
        if complete or args.audit_available_sources and available_sources_settled(status):
            destination = out / "tej-listing-snapshot-audit-after-priority.json"
            if destination.exists():
                raise ValueError("preserve the existing post-priority audit")
            try:
                report = audit(ROOT, paths[2], paths[3], destination,
                    listing_output=listing_output, physical_lifetimes=lifetimes)
            except ValueError as exc:
                if str(exc) != "source task inventory or candidate input changed during audit":
                    raise
                status["audit_state"] = "source_inventory_transition_retry"
            else:
                status.update(audit_state="complete", audit_path=str(destination),
                              audit_sha256=sha256_file(destination),
                              rejected_source_tasks=len(report["vendor_tasks_rejected"]),
                              registered_scope_complete=complete,
                              historical_source_absence_proven=False)
        atomic_write_json(out / "watch-status.json", status, durable=True)
        if states != previous:
            print(json.dumps({"observed_at_utc": status["observed_at_utc"],
                              "state_counts": states, "provider_calls": 0}, ensure_ascii=False), flush=True)
            previous = states
        if status.get("audit_state") == "complete":
            return 0 if complete and status["rejected_source_tasks"] == 0 else 75
        if (args.once or datetime.now(UTC) >= deadline
                or any(item["state"] not in {"pending", "running", "complete"} for item in status["items"])):
            return 75
        time.sleep(args.poll_seconds)


if __name__ == "__main__":
    raise SystemExit(main())
