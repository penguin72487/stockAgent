"""Reuse source-bound TAIFEX text receipts and OCR only uncovered PDF pages."""
from __future__ import annotations

import argparse
from concurrent.futures import ProcessPoolExecutor, ThreadPoolExecutor
from datetime import UTC, datetime, timedelta
import fcntl
import hashlib
import json
from pathlib import Path
import re
from time import monotonic

from downloader.artifact_io import atomic_write_json, sha256_file

CONTRACT = "taifex_pending_pdf_ocr_reconciliation_v1"
PAGE = re.compile(r"(?m)^\[PAGE ([1-9][0-9]*)\][ \t]*\n")


def _archive_pages(args):
    archive, item = args
    import pymupdf
    from scripts.download_taifex_rule_history import read_verified_raw

    raw = read_verified_raw(archive, item["document"])
    with pymupdf.open(stream=raw, filetype="pdf") as pdf:
        return len(pdf)


def _source_page_counts(archive, items, path, worklist_sha):
    if path.is_file():
        saved = json.loads(path.read_bytes())
        if saved["worklist_sha256"] == worklist_sha and set(saved["pages"]) == set(items):
            return saved["pages"]
    with ProcessPoolExecutor(max_workers=4) as pool:
        counts = dict(zip(items, pool.map(_archive_pages, ((archive, item) for item in items.values()),
                                          chunksize=16), strict=True))
    if any(n <= 0 for n in counts.values()):
        raise ValueError("An archived PDF has no verified physical pages")
    atomic_write_json(path, dict(worklist_sha256=worklist_sha, pages=counts), durable=True)
    return counts


def verified_text(receipt_path, document, count):
    """Verify only the required retained text member, including text-only mirrors."""
    if not receipt_path.is_file():
        return None
    raw_receipt = receipt_path.read_bytes()
    data = json.loads(raw_receipt)
    if (data.get("content_sha256") != document["content_sha256"]
            or data.get("source_raw_sha256") != document["raw_sha256"]
            or data.get("document_pages") != count or data.get("candidate_only") is not True
            or data.get("point_in_time_verified") is not False
            or data.get("status") not in {"complete", "partial"}):
        return None
    ref = next((item for item in data["files"] if item["path"] == "candidate.txt"), None)
    path = receipt_path.with_name("candidate.txt")
    if ref is None or not path.is_file():
        return None
    raw = path.read_bytes()
    if (len(raw) != ref["bytes"] or hashlib.sha256(raw).hexdigest() != ref["sha256"]
            or receipt_path.read_bytes() != raw_receipt):
        return None
    parts = PAGE.split(raw.decode("utf-8"))
    page_ids = [int(value) for value in parts[1::2]]
    native = [item["page"] for item in data["pages"]]
    if page_ids != sorted(set(page_ids)) or not set(page_ids) <= set(native) <= set(range(1, count + 1)):
        return None
    recognized = {page for page, body in zip(page_ids, parts[2::2], strict=True) if body.strip()
                  and any(ch.isalnum() for ch in body)}
    for row in data["pages"]:
        if row.get("extraction") != "verified_blank_render":
            continue
        name = f"page_{row['page']:03d}.png"
        pdf_image = receipt_path.with_name(name)
        witness = next((item for item in data["files"] if item["path"] == name), None)
        if witness and pdf_image.is_file() and sha256_file(pdf_image) == witness["sha256"]:
            from PIL import Image
            with Image.open(pdf_image) as image:
                if image.convert("L").getextrema() == (255, 255):
                    recognized.add(row["page"])
    return dict(receipt=str(receipt_path.absolute()), receipt_sha256=hashlib.sha256(raw_receipt).hexdigest(),
                text=str(path.absolute()), text_sha256=ref["sha256"], pages=sorted(recognized),
                profile=data["profile"])


def _adopt(item, count, roots):
    source = item["document"]
    uncovered = set(range(1, count + 1))
    adopted = []
    for root in roots:
        try:
            report = verified_text(root / "documents" / source["content_sha256"] / "receipt.json", source, count)
        except (OSError, ValueError, KeyError, TypeError):
            report = None
        if not report:
            continue
        selected = sorted(uncovered.intersection(report["pages"]))
        if selected:
            adopted.append({**report, "pages": selected})
            uncovered.difference_update(selected)
        if not uncovered:
            break
    return adopted, sorted(uncovered)


def run(args):
    archive = args.archive.resolve(strict=True)
    worklist = args.worklist.resolve(strict=True)
    worklist_sha = sha256_file(worklist)
    documents = json.loads(worklist.read_bytes())["documents"]
    items = {item["document"]["content_sha256"]: item for item in documents}
    if len(items) != len(documents) or not items:
        raise ValueError("The original OCR worklist is not a unique nonempty PDF inventory")
    output = args.output.resolve()
    output.mkdir(parents=True, exist_ok=True)
    with (output / ".reconcile.lock").open("a") as owner:
        fcntl.flock(owner.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        return _run_locked(args, archive, worklist_sha, items, output)


def _run_locked(args, archive, worklist_sha, items, output):
    started = monotonic()
    counts = _source_page_counts(archive, items, output / "source_pages.json", worklist_sha)
    roots = [output, *[path.resolve(strict=True) for path in args.retained]]
    with ThreadPoolExecutor(max_workers=8) as pool:
        values = pool.map(lambda key: _adopt(items[key], counts[key], roots), items)
        parts = dict(zip(items, values, strict=True))
    urls_total = sum(len(item["source_urls"]) for item in items.values())
    pages_total = sum(counts.values())
    leftover_at_start = sum(len(missing) for _, missing in parts.values())
    scheduled_pages = sum(len(missing) for key, (_, missing) in parts.items()
                          if not (output / "documents" / key / "receipt.json").exists())
    fresh_attempted_pages = fresh_seconds = 0

    def report(state):
        pending = {key: missing for key, (_, missing) in parts.items() if missing}
        urls_done = sum(len(items[key]["source_urls"]) for key in items.keys() - pending.keys())
        remaining = sum(map(len, pending.values()))
        observed = datetime.now(UTC)
        left_to_attempt = max(0, scheduled_pages - fresh_attempted_pages)
        estimated = round(left_to_attempt * fresh_seconds / fresh_attempted_pages) if (
            state == "ocr_remaining" and fresh_attempted_pages > 0) else None
        data = dict(contract=CONTRACT, state=state, observed_at_utc=observed.isoformat(),
            worklist_sha256=worklist_sha, documents_total=len(items), documents_complete=len(items)-len(pending),
            pages_total=pages_total, pages_covered=pages_total-remaining, missing_pages=remaining,
            source_urls_total=urls_total, source_urls_complete=urls_done, retained_pages_at_start=pages_total-leftover_at_start,
            fresh_attempted_pages=fresh_attempted_pages, unattempted_pages=left_to_attempt,
            elapsed_seconds=round(monotonic()-started, 2),
            estimated_finish_at_utc=(observed+timedelta(seconds=estimated)).isoformat()
            if estimated is not None else None, candidate_only=True, point_in_time_verified=False)
        atomic_write_json(output / "progress.json", data)
        print(json.dumps(data), flush=True)
        return pending, data

    def publish_index(state):
        if sha256_file(args.worklist) != worklist_sha:
            raise ValueError("OCR source worklist changed during reconciliation")
        pending, data = report(state)
        atomic_write_json(output / "manifest.json", {**data, "missing": pending, "documents": {
            key: {"raw_sha256": items[key]["document"]["raw_sha256"],
                  "document_pages": counts[key], "page_sources": sources}
            for key, (sources, _) in parts.items()
        }}, durable=True)

    pending, _ = report("retained_verified")
    publish_index("retained_verified" if pending else "complete")
    if not pending or not args.rapidocr_config:
        return 0

    from stockagent.ocr.rapidocr import rapidocr_engine, rapidocr_runtime

    rapidocr_runtime(args.rapidocr_config)
    from scripts.extract_taifex_rule_review_candidates import extract

    engine = rapidocr_engine(args.rapidocr_config)
    last_report = monotonic()
    try:
        for key, missing in pending.items():
            if (output / "documents" / key / "receipt.json").exists():
                continue  # Same rendition was already attempted; preserve that receipt.
            before = monotonic()
            extract(archive, output, items[key], 400, dpi=args.dpi, force_ocr=True,
                    rapidocr_config=args.rapidocr_config, selected_pages=missing, retain_unread_pages=True)
            fresh_seconds += monotonic() - before
            fresh_attempted_pages += len(missing)
            parts[key] = _adopt(items[key], counts[key], roots)
            if fresh_attempted_pages == len(missing) or monotonic() - last_report >= 15:
                report("ocr_remaining")
                last_report = monotonic()
    finally:
        engine.close()
    remaining = any(missing for _, missing in parts.values())
    publish_index("partial" if remaining else "complete")
    return int(remaining)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--archive", type=Path, required=True)
    parser.add_argument("--worklist", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--retained", type=Path, action="append", required=True)
    parser.add_argument("--rapidocr-config", type=Path)
    parser.add_argument("--dpi", type=int, choices=(300, 400), default=300)
    raise SystemExit(run(parser.parse_args()))


if __name__ == "__main__":
    main()
