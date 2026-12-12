"""Incrementally deliver small, enrollment-bound research receipts with the existing queue poll."""
import csv
import hashlib
import io
import json
from pathlib import Path
import re

CORE = ("queue-progress.json", "research/candidate-results.json", "research/candidate-results.csv")
FILES = (*CORE, "research/speed-progress.json", "research/speed-selection.json",
         "research/completed-folds.json", "research/factorial-speed.json")
LIMIT = 2 * 1024**2


def sha(raw):
    return hashlib.sha256(raw).hexdigest()


def read_small(path):
    if path.stat().st_size > LIMIT:
        raise ValueError("oversized study receipt")
    with path.open("rb") as stream:
        raw = stream.read(LIMIT + 1)
    if len(raw) > LIMIT:
        raise ValueError("oversized study receipt")
    return raw


def local_enrollments(repo, studies):
    result = {}
    for root in studies:
        base = repo / root
        if not (base / "request.json").is_file() or not (base / "research/target.json").is_file():
            continue
        try:
            request_sha = sha(read_small(base / "request.json"))
        except (OSError, ValueError):
            continue
        local_files = {}
        for name in FILES:
            try:
                local_files[name] = sha(read_small(base / name))
            except (OSError, ValueError):
                continue
        result[str(root)] = dict(request=request_sha, files=local_files)
    return result


def collect(repo, known):
    changes = {}
    for name, local in known.items():
        base = repo / name
        try:
            if sha(read_small(base / "request.json")) != local["request"]:
                changes[name] = {"error": "enrollment differs"}
                continue
            docs = {f: read_small(base / f) for f in FILES if (base / f).is_file()}
            if not set(CORE).issubset(docs):
                changes[name] = {"error": "awaiting complete publication"}
            elif any(sha(body) != local["files"].get(f) for f, body in docs.items()):
                changes[name] = {"documents": {f: body.decode("utf-8") for f, body in docs.items()}}
        except (OSError, ValueError) as exc:
            changes[name] = {"error": str(exc)[:200]}
    return changes


def apply_receipts(repo, known, changes):
    from downloader.artifact_io import atomic_write_bytes
    result = {}
    for name, entry in changes.items():
        if name not in known:
            continue
        base = repo / name
        try:
            if entry.get("error"):
                raise ValueError(entry["error"])
            docs = entry["documents"]
            if not set(CORE) <= docs.keys() <= set(FILES):
                raise ValueError("unexpected study receipt paths")
            evidence = {key: value.encode("utf-8") for key, value in docs.items()}
            if any(len(body) > LIMIT for body in evidence.values()):
                raise ValueError("oversized study receipt")
            request = read_small(base / "request.json")
            digest = sha(request)
            order = json.loads(request)["case_order"]
            q, r = (json.loads(evidence[k]) for k in CORE[:2])
            complete = {k for k, v in q["jobs"].items() if v["state"] == "complete"}
            if (digest != known[name]["request"] or q["request_sha256"] != digest or r["request"]["sha256"] != digest
                    or r["target"]["sha256"] != sha(read_small(base / "research/target.json")) or order != q["case_order"]
                    or set(order) != set(q["jobs"]) or complete != set(r["cases"]) or r["completed"] != len(complete)):
                raise ValueError("results and queue do not form one enrolled publication")
            local_q = base / CORE[0]
            if local_q.exists():
                try:
                    old = json.loads(read_small(local_q))
                except ValueError:
                    old = {}
                if (old.get("request_sha256") == digest and
                        (old.get("updated_at", "") > q["updated_at"] or
                         not {k for k,v in old.get("jobs", {}).items() if v["state"]=="complete"} <= complete)):
                    raise ValueError("remote publication would regress the local queue")
            csv_rows = list(csv.DictReader(io.StringIO(docs[CORE[2]])))
            if len(csv_rows) != len(complete) or {row["case"] for row in csv_rows} != complete:
                raise ValueError("CSV and results refer to different completed cases")
            for optional in FILES[3:]:
                if optional in evidence:
                    receipt = json.loads(evidence[optional])
                    if (optional != "research/speed-progress.json" or "request" in receipt) and receipt["request"]["sha256"] != digest:
                        raise ValueError("research receipt refers to a different request")
            for row in csv_rows:
                key = row["case"]; item = r["cases"][key]
                if int(row["position"]) != item["position"]:
                    raise ValueError("CSV position disagrees with the enrolled comparison")
                for tag, member in (("model","checkpoint_best.pt"),("backtest","test_backtest.npz")):
                    ref = item[tag]
                    if Path(ref["path"]) != base/key/"fold_14"/member or not re.fullmatch("[0-9a-f]{64}",ref["sha256"]):
                        raise ValueError("unexpected model or backtest reference")
            # The queue is the last publication step. A partial prior write
            # still differs from the remote digests and is retried next poll.
            for f in (*FILES[1:], FILES[0]):
                if f in evidence and (not (base/f).is_file() or sha(read_small(base/f)) != sha(evidence[f])):
                    atomic_write_bytes(base/f, evidence[f])
            result[name] = {"completed": len(complete), "state": q["state"]}
        except (KeyError, TypeError, OSError, ValueError) as exc:
            result[name] = {"error": str(exc)[:200]}
    return result
