"""Archive exchange-filed financial statements for unresolved ETF quarters."""

from __future__ import annotations

import argparse
from collections import defaultdict
from datetime import UTC, datetime, timedelta
import fcntl
import hashlib
import json
import os
from pathlib import Path
import re
import sys
import time
from zoneinfo import ZoneInfo

import requests
from bs4 import BeautifulSoup

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))
from downloader.artifact_io import atomic_write_bytes, atomic_write_text
from downloader.download_tw_public_data import (
    OFFICIAL_ETF_FILING_INDEXES,
    collect_parquet,
    _fetch_twse_fund_financial_report,
    _http_get,
    source_exists,
)
from downloader.tw_etf_sitca import normalize_fund_name
from downloader.tw_research_official_reports import (
    CATHAY_ANNUAL_REPORTS,
    CATHAY_HALF_YEAR_FILING_PATH,
    reviewed_exchange_statements,
)

ENDPOINT = "https://doc.twse.com.tw/server-java/t57sb01"
FILING = re.compile(
    r"/nas/(?:o_)?t78fun/(\d{4})/([A-Z\d]+)_\d+_06_(00[0-9A-Z]+)_(\d{4})0([1-4])\.pdf"
)
# Older exchange indexes can name an umbrella and leave the ticker empty.
# The actual subfund and balances still require verification inside the PDF.
CATHAY_UMBRELLAS = {
    "00655L": "國泰A50傘型基金",
    "00656R": "國泰A50傘型基金",
    "00663L": "國泰臺指ETF傘型基金",
    "00664R": "國泰臺指ETF傘型基金",
    "00736": "國泰趨勢ETF傘型基金",
}


def indexed_names(source, resources):
    import polars as pl

    names = defaultdict(set)
    if resources:
        for spec in OFFICIAL_ETF_FILING_INDEXES:
            path = source / (spec.name + ".parquet")
            if source_exists(path):
                frame = collect_parquet(
                    path,
                    lambda scan: (
                        scan.filter(pl.col("filing_path").is_in(resources))
                        .select("filing_path", "fund_name")
                        .unique()
                    ),
                )
                for key, name in frame.iter_rows():
                    if name:
                        names[key].add(normalize_fund_name(name))
    return {key: group.pop() for key, group in names.items() if len(group) == 1}


def statement_matches(entry, issuer, symbol, quarter, name):
    if entry["quarter"] != quarter or entry["issuer"] != issuer:
        return False
    if entry["symbol"]:
        return entry["symbol"] == symbol
    # Older exchange records carry the legal fund (or umbrella) name in place of a ticker.
    # The archived document still requires its own subfund and position readback.
    aliases = {name} if name else set()
    if name and "傘型" in name and "基金之" in name:
        aliases.add(name.split("基金之", 1)[0] + "基金")
    if issuer == "A00037" and symbol in CATHAY_UMBRELLAS:
        aliases.add(normalize_fund_name(CATHAY_UMBRELLAS[symbol]))
    return normalize_fund_name(entry["fund_name"]) in aliases


def retained_statement(source, doc, candidates):
    for receipt, expected_digest, published in candidates:
        clock = datetime.fromisoformat(published)
        catalog_clock = f"{clock.year - 1911}/{clock:%m/%d %H:%M:%S}"
        url = f"{ENDPOINT}?step=1&colorchg=1&co_id={doc['issuer']}&year={doc['year'] - 1911}&mtype=D&CK=4&fund_no="
        raw_root = source / "raw/mops_etf_quarterly_filing_holdings"
        raw = raw_root / str(receipt.get("raw_file") or "")
        if (
            doc["catalog_uploaded_at_roc"] != catalog_clock
            or receipt.get("sha256") != expected_digest
            or receipt.get("alternate_source_url") != url
            or not raw.is_file()
            or raw.is_symlink()
            or not raw.resolve().is_relative_to(raw_root.resolve())
            or raw.stat().st_size != doc["catalog_size_bytes"]
        ):
            continue
        try:
            observed = datetime.fromisoformat(receipt["observed_at_utc"])
        except (KeyError, TypeError, ValueError):
            continue
        if observed.tzinfo is None or observed > datetime.now(UTC):
            continue
        body = raw.read_bytes()
        if (
            body.startswith(b"%PDF-")
            and hashlib.sha256(body).hexdigest() == expected_digest
        ):
            return body, url, observed.isoformat()
    return None


def save_state(path, value):
    atomic_write_text(
        path, json.dumps(value, ensure_ascii=False) + "\n", durable=True, mode=0o600
    )


def file_identity(path):
    stat = path.stat()
    return [stat.st_dev, stat.st_ino, stat.st_size, stat.st_mtime_ns, stat.st_ctime_ns]


def catalog_documents(raw: bytes, issuer: str, year: int) -> list[dict]:
    soup = BeautifulSoup(raw, "html.parser", from_encoding="cp950")
    if "基金財務報告書" not in soup.get_text():
        if "查無" in soup.get_text() and "資料" in soup.get_text():
            return []
        raise ValueError("unrecognized exchange financial-report index")
    result = []
    for tr in soup.find_all("tr"):
        cells = [
            " ".join(td.stripped_strings) for td in tr.find_all("td", recursive=False)
        ]
        if len(cells) != 13 or cells[0] != issuer or cells[6] != "基金財務報告書":
            continue
        period = re.fullmatch(r"(\d+)\s*年\s*第([一二三四])季", cells[5])
        if not period or int(period[1]) + 1911 != year:
            continue
        quarter = "一二三四".index(period[2]) + 1
        filename, length, clock = cells[10:13]
        encoded = f"{year}_{quarter:02}_{issuer}_"
        source_link = tr.find("a", href=True)
        expected_link = f'javascript:readfile2("D","{issuer}","{filename}");'
        if (
            not re.fullmatch(re.escape(encoded) + r"[A-Za-z\d_]+\.pdf", filename)
            or not re.fullmatch(r"\d{1,3}(?:,\d{3})*|\d+", length)
            or not re.fullmatch(r"\d{2,3}/\d\d/\d\d \d\d:\d\d:\d\d", clock)
            or not source_link
            or source_link["href"].strip() != expected_link
            or int(length.replace(",", "")) <= 0
        ):
            continue
        result.append(
            {
                "issuer": issuer,
                "year": year,
                "quarter": quarter,
                "symbol": cells[2],
                "fund_name": cells[4],
                "file": filename,
                "catalog_size_bytes": int(length.replace(",", "")),
                "catalog_uploaded_at_roc": clock,
            }
        )
    if not result:
        raise ValueError(
            "exchange index returned no verifiable file rows for this issuer and year"
        )
    return result


def stage(source: Path, output: Path, *, max_documents: int, timeout: int = 25) -> dict:
    output.mkdir(parents=True, exist_ok=True)
    with (output / ".stage.lock").open("a+") as owner:
        try:
            fcntl.flock(owner, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            return {"state": "owned"}
        checkpoint = source / "state/mops_etf_quarterly_filing_holdings.json"
        if not checkpoint.is_file():
            return {"state": "waiting_for_filing_index"}
        source_state = json.loads(checkpoint.read_bytes())
        if source_state.get("financial_statement_review_version") != 1:
            return {"state": "waiting_for_filing_readback"}
        original = source_state["filings"]
        groups = defaultdict(list)
        retained = defaultdict(list)
        known = {key: (row[0], row[1]) for key, row in CATHAY_ANNUAL_REPORTS.items()}
        clocks = {key: row[-1] for key, row in CATHAY_ANNUAL_REPORTS.items()}
        reviewed = reviewed_exchange_statements()
        clocks.update({key: row["published_at"] for key, row in reviewed.items()})
        known.update(
            {key: (row["file"], row["sha256"]) for key, row in reviewed.items()}
        )
        targets, documents, failures = {}, {}, {}
        for key, rec in original.items():
            match = FILING.fullmatch(key)
            if key in known:
                # Keep acquired documents in the same progress denominator when the
                # working-table owner adopts their reviewed positions.
                filename, sha = known[key]
                retained[filename].append((rec, sha, clocks[key]))
                receipt = output / (filename + ".receipt.json")
                if receipt.is_file():
                    meta = json.loads(receipt.read_bytes())
                    if (
                        meta.get("sha256") == sha
                        and meta.get("file") == filename
                        and meta.get("catalog_size_bytes")
                    ):
                        targets[key] = [filename]
                        documents[filename] = meta
            if (
                match
                and match[1] == match[4]
                and (
                    key in known
                    or rec.get("state") in {"parse_pending", "verified_partial"}
                )
                and key != CATHAY_HALF_YEAR_FILING_PATH
            ):
                groups[(match[2], int(match[1]))].append((key, match[3], int(match[5])))
        names = indexed_names(
            source, [k for demands in groups.values() for k, _, _ in demands]
        )
        indexes = output / "indexes"
        indexes.mkdir(exist_ok=True)
        today = datetime.now(ZoneInfo("Asia/Taipei")).date()
        deadline = time.monotonic() + 440
        pending_index = set()
        for (issuer, year), demands in sorted(groups.items()):
            idx = indexes / f"{issuer}-{year}.json"
            previous = json.loads(idx.read_bytes()) if idx.is_file() else {}
            entries = previous.get("files", [])
            checked = previous.get("checked_on")
            # Refresh unresolved historical links when the public catalog changes.
            now = datetime.now(UTC)
            retry_at = (
                datetime.fromisoformat(previous["retry_at_utc"])
                if previous.get("retry_at_utc")
                else now
            )
            if (
                checked != today.isoformat()
                and now >= retry_at
                and time.monotonic() + timeout < deadline
            ):
                params = {
                    "step": "1",
                    "colorchg": "1",
                    "co_id": issuer,
                    "year": str(year - 1911),
                    "mtype": "D",
                    "CK": "4",
                    "fund_no": "",
                }
                try:
                    response = _http_get(
                        ENDPOINT,
                        params=params,
                        timeout=timeout,
                        verify_ssl=requests.certs.where(),
                        retries=0,
                        retry_security_blocks=False,
                        conditional_etag=previous.get("etag"),
                        conditional_modified_since=previous.get("last_modified"),
                    )
                    if response.status_code == 304:
                        digest = previous.get("sha256", "")
                        archive = indexes / f"{issuer}-{year}.{digest}.html"
                        if (
                            not archive.is_file()
                            or hashlib.sha256(archive.read_bytes()).hexdigest()
                            != digest
                        ):
                            raise ValueError(
                                "conditional index response has no matching retained original"
                            )
                    else:
                        raw = response.content
                        entries = catalog_documents(raw, issuer, year)
                        digest = hashlib.sha256(raw).hexdigest()
                        archive = indexes / f"{issuer}-{year}.{digest}.html"
                        if not archive.exists():
                            atomic_write_bytes(archive, raw, durable=True, mode=0o600)
                    previous = {
                        "checked_on": today.isoformat(),
                        "url": response.url,
                        "etag": response.headers.get(
                            "ETag",
                            previous.get("etag")
                            if response.status_code == 304
                            else None,
                        ),
                        "last_modified": response.headers.get(
                            "Last-Modified",
                            previous.get("last_modified")
                            if response.status_code == 304
                            else None,
                        ),
                        "sha256": digest,
                        "files": entries,
                    }
                except (requests.RequestException, ValueError, OSError) as error:
                    attempt = previous.get("consecutive_errors", 0) + 1
                    delay = min(3600, 60 * 2 ** min(attempt - 1, 6))
                    previous = {
                        **previous,
                        "last_error": str(error)[:220],
                        "consecutive_errors": attempt,
                        "retry_at_utc": (
                            datetime.now(UTC) + timedelta(seconds=delay)
                        ).isoformat(),
                    }
                save_state(idx, previous)
            if previous.get("last_error"):
                failures[f"{issuer}-{year}"] = previous["last_error"]
            for key, symbol, quarter in demands:
                if previous.get("checked_on") != today.isoformat():
                    pending_index.add(key)
                matches = [
                    item
                    for item in entries
                    if statement_matches(item, issuer, symbol, quarter, names.get(key))
                    or (
                        item["quarter"] == quarter
                        and key in known
                        and item["file"] == known[key][0]
                    )
                ]
                targets[key] = sorted(
                    set(targets.get(key, ())) | {item["file"] for item in matches}
                )
                for item in matches:
                    prior = documents.get(item["file"])
                    if (
                        prior is None
                        or item["catalog_uploaded_at_roc"]
                        > prior["catalog_uploaded_at_roc"]
                    ):
                        documents[item["file"]] = item
                    elif (
                        prior["catalog_uploaded_at_roc"]
                        == item["catalog_uploaded_at_roc"]
                        and prior["catalog_size_bytes"] != item["catalog_size_bytes"]
                    ):
                        raise ValueError(
                            f"conflicting byte lengths for the same exchange filing {item['file']}"
                        )
        candidates, archived, speeds = [], {}, []
        progress_path = output / "progress.json"
        old_progress = (
            json.loads(progress_path.read_bytes()) if progress_path.is_file() else {}
        )
        verified_files = {}
        for filename, doc in documents.items():
            body, manifest = output / filename, output / (filename + ".receipt.json")
            receipt = json.loads(manifest.read_bytes()) if manifest.is_file() else {}
            identity = (
                file_identity(body)
                if body.is_file() and not body.is_symlink()
                else None
            )
            if (
                identity
                and not manifest.is_symlink()
                and receipt.get("file") == filename
                and re.fullmatch(r"[0-9a-f]{64}", str(receipt.get("sha256", "")))
                and receipt.get("state") == "source_archived"
                and receipt.get("catalog_uploaded_at_roc")
                == doc["catalog_uploaded_at_roc"]
                and identity[2] == doc["catalog_size_bytes"]
                and (
                    [receipt["sha256"], identity]
                    == old_progress.get("verified_files", {}).get(filename)
                    or hashlib.sha256(body.read_bytes()).hexdigest()
                    == receipt["sha256"]
                )
            ):
                archived[filename] = receipt["sha256"]
                verified_files[filename] = [receipt["sha256"], identity]
                if receipt.get("transfer_seconds", 0) > 0:
                    speeds.append(
                        (doc["catalog_size_bytes"], receipt["transfer_seconds"])
                    )
            else:
                candidates.append(doc)

        def status():
            from downloader.tw_etf_financial_supplement import (
                materialize_reviewed_positions,
            )

            supplements = {}
            for symbol, period in (
                ("00982T", None),
                ("00736", None),
                ("00790B", "2023-12-31"),
                ("00884B", "2024-06-30"),
            ):
                try:
                    report = materialize_reviewed_positions(output, symbol, period)
                except (OSError, ValueError, KeyError) as error:
                    failures[symbol + "-position-review"] = str(error)[:220]
                else:
                    if report:
                        supplements[symbol] = report
            total = sum(i["catalog_size_bytes"] for i in documents.values())
            stored = sum(documents[i]["catalog_size_bytes"] for i in archived)
            rate = (
                sum(n for n, _ in speeds) / sum(s for _, s in speeds)
                if len(speeds) >= 2
                else None
            )
            return {
                "contract": "twse_etf_financial_statement_archive_v1",
                "observed_at_utc": datetime.now(UTC).isoformat(),
                "quarters": len(targets),
                "unresolved_quarters": sum(
                    original[k].get("state") in {"parse_pending", "verified_partial"}
                    for k in targets
                ),
                "index_pending_quarters": len(pending_index),
                "unresolved_quarters_checked": len(targets) - len(pending_index),
                "adopted_quarters": sum(
                    original[k]
                    .get("alternate_source_url", "")
                    .startswith("https://doc.twse.com.tw/")
                    and original[k].get("sha256") == archived.get(files[0])
                    for k, files in targets.items()
                    if files
                ),
                "catalog_no_match_quarters": sum(
                    not v and k not in pending_index for k, v in targets.items()
                ),
                "matched_quarters": sum(bool(v) for v in targets.values()),
                "documents": len(documents),
                "archived": len(archived),
                "estimated_bytes": total,
                "archived_bytes": stored,
                "transfer_samples": len(speeds),
                "remaining_transfer_seconds": round((total - stored) / rate)
                if rate
                else None,
                "quarter_documents": targets,
                "archived_sha256": archived,
                "verified_files": verified_files,
                "failures": failures,
                "additional_reports": supplements,
            }

        save_state(progress_path, status())
        # Start at the smallest missing original. Preserve versions and retry failed
        # documents in rotation so one slow report cannot starve other quarters.
        attempt_file = output / "attempts.json"
        attempts = (
            json.loads(attempt_file.read_bytes()) if attempt_file.is_file() else {}
        )
        attempts = {
            k: value if isinstance(value, dict) else {"started_at_utc": value}
            for k, value in attempts.items()
        }
        now = datetime.now(UTC).isoformat()
        for doc in candidates:
            prior = attempts.get(doc["file"], {})
            if prior.get("last_error"):
                failures[doc["file"]] = prior["last_error"]
        due = [
            d
            for d in candidates
            if attempts.get(d["file"], {}).get("retry_at_utc", "") <= now
        ]
        for doc in sorted(
            due,
            key=lambda d: (
                attempts.get(d["file"], {}).get("started_at_utc", ""),
                d["catalog_size_bytes"],
                d["file"],
            ),
        )[:max_documents]:
            if time.monotonic() >= deadline:
                break
            filename = doc["file"]
            attempts[filename] = {
                **attempts.get(filename, {}),
                "started_at_utc": datetime.now(UTC).isoformat(),
            }
            save_state(attempt_file, attempts)
            try:
                started = time.monotonic()
                local = retained_statement(source, doc, retained[filename])
                if local:
                    raw, source_url, observed = local
                else:
                    response = _fetch_twse_fund_financial_report(
                        filename,
                        argparse.Namespace(timeout=timeout, retry_backoff=1),
                        issuer=doc["issuer"],
                        expected_size=doc["catalog_size_bytes"],
                    )
                    raw, source_url, observed = (
                        response.content,
                        response.url,
                        datetime.now(UTC).isoformat(),
                    )
                if (
                    not raw.startswith(b"%PDF-")
                    or len(raw) != doc["catalog_size_bytes"]
                ):
                    raise ValueError(
                        "exchange PDF signature or size differs from the catalog"
                    )
                digest = hashlib.sha256(raw).hexdigest()
                body, manifest = (
                    output / filename,
                    output / (filename + ".receipt.json"),
                )
                if body.is_symlink() or manifest.is_symlink():
                    raise ValueError(
                        "financial statement archive paths must be regular files"
                    )
                # Keep an earlier catalog version and its precise receipt at a fixed name.
                old = None
                if body.exists():
                    old = hashlib.sha256(body.read_bytes()).hexdigest()
                    if old != digest:
                        version = output / f"{filename}.{old}"
                        if not version.exists():
                            os.link(body, version)
                        old_receipt = version.with_name(version.name + ".receipt.json")
                        if (
                            manifest.is_file()
                            and not old_receipt.exists()
                            and json.loads(manifest.read_bytes()).get("sha256") == old
                        ):
                            os.link(manifest, old_receipt)
                if old != digest:
                    atomic_write_bytes(body, raw, durable=True, mode=0o600)
                if hashlib.sha256(body.read_bytes()).hexdigest() != digest:
                    raise OSError("archived financial statement failed readback")
                elapsed = (
                    0 if local else max(0.001, round(time.monotonic() - started, 3))
                )
                save_state(
                    manifest,
                    {
                        **doc,
                        "state": "source_archived",
                        "sha256": digest,
                        "size": len(raw),
                        "source_url": source_url,
                        "acquisition": "retained_official_receipt"
                        if local
                        else "official_download",
                        "observed_at_utc": observed,
                        "transfer_seconds": elapsed,
                    },
                )
                archived[filename] = digest
                verified_files[filename] = [digest, file_identity(body)]
                if elapsed:
                    speeds.append((len(raw), elapsed))
                attempts.pop(filename)
                failures.pop(filename, None)
            except (requests.RequestException, OSError, ValueError) as error:
                failures[filename] = str(error)[:220]
                tries = attempts[filename].get("consecutive_errors", 0) + 1
                attempts[filename].update(
                    consecutive_errors=tries,
                    last_error=failures[filename],
                    retry_at_utc=(
                        datetime.now(UTC)
                        + timedelta(seconds=min(3600, 60 * 2 ** min(tries - 1, 6)))
                    ).isoformat(),
                )
            save_state(attempt_file, attempts)
            save_state(progress_path, status())
        current = status()
        save_state(progress_path, current)
        return current


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--source", type=Path, default=ROOT / "data_tw_public")
    parser.add_argument(
        "--output",
        type=Path,
        default=ROOT
        / "artifacts/data_refresh/tw_public/etf-filings/financial-statements",
    )
    parser.add_argument("--max-documents", type=int, default=1)
    parser.add_argument("--with-association", action="store_true")
    args = parser.parse_args()
    if args.max_documents < 0:
        parser.error("max-documents must be nonnegative")
    if args.with_association:
        from concurrent.futures import ThreadPoolExecutor
        from scripts.stage_tw_etf_sitca_holdings import stage as association_stage

        with ThreadPoolExecutor(max_workers=1) as executor:
            association_task = executor.submit(
                association_stage,
                args.source,
                args.output.parent / "association-quarterly",
            )
            result = stage(args.source, args.output, max_documents=args.max_documents)
            association_result = association_task.result()
            print(
                json.dumps(
                    {
                        "association_funds_verified": len(
                            association_result.get("matched", {})
                        ),
                        "association_failed_catalogs": len(
                            association_result.get("source_errors", {})
                        ),
                    }
                )
            )
    else:
        result = stage(args.source, args.output, max_documents=args.max_documents)
    print(
        json.dumps(
            {k: v for k, v in result.items() if not isinstance(v, dict)},
            ensure_ascii=False,
        )
    )
