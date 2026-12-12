"""Locate association disclosures for missing MOPS ETF quarters in the published date selector."""

from collections import defaultdict
from datetime import UTC, datetime
from decimal import InvalidOperation
import fcntl
import hashlib
import json
from pathlib import Path
import re
import time
from zoneinfo import ZoneInfo

from bs4 import BeautifulSoup
import polars as pl
import requests
from downloader.artifact_io import atomic_write_bytes, atomic_write_text
from downloader.download_tw_public_data import (
    OFFICIAL_ETF_FILING_INDEXES,
    _http_get,
    collect_parquet,
    source_exists,
)
from downloader.tw_etf_sitca import PREFIX, URL, positions, response_table


def _save(path, content):
    atomic_write_text(
        path, json.dumps(content, ensure_ascii=False) + "\n", durable=True, mode=0o600
    )


def retain_table(folder, raw, observed):
    identity, groups = response_table(raw)
    ym, issuer = identity
    if not re.fullmatch(r"\d{6}", ym or "") or not re.fullmatch(
        r"A\d{4}", issuer or ""
    ):
        raise ValueError("SITCA result lacks a valid selected date and manager")
    digest = hashlib.sha256(raw).hexdigest()
    archive = folder / "tables" / f"{ym}-{issuer}.{digest}.html"
    archive.parent.mkdir(parents=True, exist_ok=True)
    if not archive.is_file():
        atomic_write_bytes(archive, raw, durable=True, mode=0o600)
    if hashlib.sha256(archive.read_bytes()).hexdigest() != digest:
        raise ValueError("SITCA original or its local hash changed")
    rec = {
        "sha256": digest,
        "relative_path": str(archive.relative_to(folder)),
        "source_url": URL,
        "observed_at_utc": observed,
    }
    _save(archive.parent / f"{ym}-{issuer}.json", rec)
    return identity, groups, rec


def stage(source: Path, folder: Path):
    folder.mkdir(parents=True, exist_ok=True)
    with (folder / ".owner").open("a+") as handle:
        try:
            fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            return {"state": "owned"}
        state = json.loads(
            (source / "state/mops_etf_quarterly_filing_holdings.json").read_bytes()
        )
        if state.get("financial_statement_review_version") != 1:
            return {"state": "waiting_for_filing_readback"}
        index_path = folder / "index.json"
        old = json.loads(index_path.read_bytes()) if index_path.is_file() else {}
        matched = old.get("matched", {})
        needed = {
            k for k, v in state["filings"].items() if v.get("state") == "parse_pending"
        }
        # The original acceptance remains durable when the native owner adopts it.
        needed.update(
            k
            for k in matched
            if state["filings"].get(k, {}).get("state")
            in {"parse_pending", "verified_partial"}
        )
        scope_hash = hashlib.sha256(json.dumps(sorted(needed)).encode()).hexdigest()
        day = datetime.now(ZoneInfo("Asia/Taipei")).date().isoformat()
        if (
            old.get("parser_version") == 2
            and old.get("checked_on") == day
            and old.get("scope_sha256") == scope_hash
            and len(old.get("outcomes", {})) == len(needed)
            and not old.get("source_errors")
            and "scheduled" not in old["outcomes"].values()
        ):
            return old
        demand = defaultdict(dict)
        for spec in OFFICIAL_ETF_FILING_INDEXES:
            p = source / (spec.name + ".parquet")
            if not source_exists(p):
                continue
            rows = collect_parquet(
                p,
                lambda t: (
                    t.filter(pl.col("filing_path").is_in(sorted(needed)))
                    .sort("_downloaded_at_utc")
                    .unique(subset="filing_path", keep="last")
                    .select(
                        "filing_path",
                        "date",
                        "fund_name",
                        "fund_symbol",
                        "market",
                        "manager_code",
                    )
                ),
            )
            for filing in rows.to_dicts():
                manager = filing["manager_code"]
                if re.fullmatch(r"A\d+", manager):
                    demand[
                        (
                            filing["date"][:7].replace("-", ""),
                            f"A{int(manager[1:]):04d}",
                        )
                    ][filing["filing_path"]] = filing
        now = datetime.now(UTC)
        day = now.astimezone(ZoneInfo("Asia/Taipei")).date().isoformat()
        form_path = folder / "form.html"
        ck = folder / "form.json"
        checked = json.loads(ck.read_bytes()) if ck.exists() else {}
        opts = dict(
            timeout=45,
            verify_ssl=requests.certs.where(),
            retries=0,
            retry_security_blocks=False,
        )
        if (
            checked.get("day") != day
            or not form_path.is_file()
            or hashlib.sha256(form_path.read_bytes()).hexdigest()
            != checked.get("sha256")
        ):
            response = _http_get(URL, **opts)
            if response.url != URL:
                raise ValueError("SITCA report form redirected")
            soup = BeautifulSoup(response.content.decode("utf-8-sig"), "lxml")
            if not soup.find("select", attrs={"name": PREFIX + "ddlQ_YM"}):
                raise ValueError("SITCA quarter selector missing")
            atomic_write_bytes(form_path, response.content, durable=True, mode=0o600)
            _save(
                ck, {"day": day, "sha256": hashlib.sha256(response.content).hexdigest()}
            )
        form = form_path.read_bytes()
        soup = BeautifulSoup(form.decode("utf-8-sig"), "lxml")
        quarters = {
            o["value"]
            for o in soup.find("select", attrs={"name": PREFIX + "ddlQ_YM"}).select(
                "option[value]"
            )
        }
        firms = {
            o["value"]
            for o in soup.find("select", attrs={"name": PREFIX + "ddlQ_Comid"}).select(
                "option[value]"
            )
        }
        cutoff = time.monotonic() + 300
        outcomes, errors = {}, {}

        def publish():
            result = {
                "contract": "sitca_etf_quarterly_gap_supplement_v1",
                "observed_at_utc": datetime.now(UTC).isoformat(),
                "source_url": URL,
                "parser_version": 2,
                "checked_on": day,
                "scope_sha256": scope_hash,
                "available_periods": sorted(quarters),
                "targets": len(needed),
                "outcomes": outcomes,
                "matched": matched,
                "source_errors": errors,
            }
            _save(index_path, result)
            return result

        for (ym, issuer), targets in sorted(demand.items(), reverse=True):
            if ym not in quarters or issuer not in firms:
                outcomes.update(dict.fromkeys(targets, "outside_published_selector"))
                continue
            head = folder / "tables" / f"{ym}-{issuer}.json"
            try:
                if head.is_file():
                    rec = json.loads(head.read_bytes())
                    raw = (folder / rec["relative_path"]).read_bytes()
                    if hashlib.sha256(raw).hexdigest() != rec["sha256"]:
                        raise ValueError("SITCA archived response failed readback")
                    identity, groups = response_table(raw)
                else:
                    if time.monotonic() >= cutoff:
                        outcomes.update(dict.fromkeys(targets, "scheduled"))
                        continue
                    current = soup
                    # Selecting a different quarter can reset the manager on ASP.NET.
                    # Use the returned form state, and accept only the returned selection.
                    for _ in range(2):
                        body = {
                            el["name"]: el.get("value", "")
                            for el in current.select("form input[type=hidden][name]")
                        }
                        body.update(
                            {
                                PREFIX + "rdo1": "rbComid",
                                PREFIX + "ddlQ_YM": ym,
                                PREFIX + "ddlQ_Comid": issuer,
                                PREFIX + "BtnQuery": "查詢",
                            }
                        )
                        response = _http_get(URL, form=body, **opts)
                        if response.url != URL:
                            raise ValueError("SITCA result redirected")
                        identity, groups, rec = retain_table(
                            folder, response.content, datetime.now(UTC).isoformat()
                        )
                        if identity == (ym, issuer):
                            break
                        current = BeautifulSoup(
                            response.content.decode("utf-8-sig"), "lxml"
                        )
                if identity != (ym, issuer):
                    raise ValueError("SITCA returned a different period or manager")
                for key, filing in targets.items():
                    rows = positions(identity, groups, filing)
                    if rows:
                        matched[key] = {
                            **rec,
                            "rows": len(rows),
                            "source_fund_name": rows[0]["source_fund_name"],
                        }
                    outcomes[key] = (
                        "reported_threshold_holdings"
                        if rows
                        else "fund_not_identified_in_selected_table"
                    )
            except (
                KeyError,
                OSError,
                ValueError,
                InvalidOperation,
                requests.RequestException,
            ) as error:
                errors[ym + "-" + issuer] = str(error)[:200]
                outcomes.update(dict.fromkeys(targets, "waiting_for_source_validation"))
            publish()
        return publish()
