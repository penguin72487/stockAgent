"""Join the phase observer to the existing native signal clocks (read only)."""

from __future__ import annotations

from datetime import datetime
import json
import math
import os
from pathlib import Path
import re
from zoneinfo import ZoneInfo


TAIPEI = ZoneInfo("Asia/Taipei")
OPENING_LOG = Path("artifacts/live/tw_day_trade_simulation/opening_signal_latency.jsonl")
MAX_OPENING_WINDOW_BYTES = 16 * 1024 * 1024
INPUT_DISPATCH_CONTRACT = "same_process_monotonic_ready_to_dispatch_v1"
PUBLIC_DISPLAY_GOAL_MS = 1_000


def through_clock(value):
    if not isinstance(value, str):
        raise ValueError("missing clock")
    parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if parsed.utcoffset() is None:
        raise ValueError("clock needs time zone")
    return parsed.astimezone(TAIPEI)


def _clock(value):
    try:
        return through_clock(value)
    except (OverflowError, ValueError):
        return None


def native_discord_warmup_evidence(repo: Path, expected, *, now: datetime) -> dict:
    """Read one current publication of the process-owned warmup receipt."""
    path = repo / "artifacts/discord_bot/service_status.json"
    observed = now.astimezone(TAIPEI).isoformat()
    try:
        with path.open("rb") as stream:
            raw = stream.read(1024**2 + 1)
        if len(raw) > 1024**2:
            raise ValueError("unexpected Discord status size")
        current = json.loads(raw)
        if not isinstance(current, dict):
            raise ValueError("expected Discord status object")
    except (OSError, ValueError):
        return {"status": "native_status_unavailable", "observed_at": observed}
    warm = _mapping(current.get("startup_inference_warmup"))
    updated = _clock(current.get("updated_at"))
    started = _clock(warm.get("started_at"))
    completed = _clock(warm.get("completed_at"))
    owner_started = _clock(current.get("run_started_at"))
    run_id = current.get("run_id")
    rows = warm.get("markets")
    rows = rows if isinstance(rows, list) else []
    mode_rows = {row["market"]: row for row in rows
        if isinstance(row, dict) and isinstance(row.get("market"), str)}
    ready = sorted(market for market, row in mode_rows.items() if row.get("status") == "ready"
                   and isinstance(row.get("checkpoint_fingerprint"), str) and row["checkpoint_fingerprint"])
    status = "warmup_not_accepted"
    if not updated or (now - updated).total_seconds() > 15 or updated > now:
        status = "native_status_clock_unverified"
    elif (not run_id or warm.get("run_id") != run_id or current.get("simulation_only") is not True
          or current.get("production_order_possible") is not False):
        status = "warmup_not_current_paper_owner"
    elif warm.get("status") in ("pending", "running", "degraded"):
        status = str(warm["status"])
    elif (warm.get("status") == "ready" and current.get("discord_connected") is True
          and warm.get("model_cache_resident_ready") is True and owner_started and started and completed
          and owner_started <= started <= completed <= updated
          and len(rows) == len(mode_rows) == len(expected)
          and warm.get("ready_count") == warm.get("market_count") == len(expected)
          and set(ready) == set(expected)):
        status = "accepted_all_current_resident_modes"
    return {"status": status, "observed_at": observed, "run_id": run_id,
        "started_at": warm.get("started_at"), "completed_at": warm.get("completed_at"),
        "elapsed_seconds": warm.get("elapsed_seconds"), "ready_modes": ready,
        "expected_modes": sorted(expected),
        "failures": {market: str(row.get("error_type") or "unknown")[:80]
                     for market, row in mode_rows.items() if row.get("status") == "failed"}}


def _mapping(value):
    return value if isinstance(value, dict) else {}


def milliseconds(later, earlier):
    return round((later - earlier).total_seconds() * 1_000, 3)


def opening_log_anchor(path: Path) -> dict:
    """Fence this observation to newly appended bytes, without scanning history."""
    try:
        with path.open("rb") as stream:
            info = os.fstat(stream.fileno())
            if info.st_size:
                stream.seek(info.st_size - 1)
                if stream.read(1) != b"\n":
                    return {"status": "partial_tail_at_arm"}
            return {"status": "armed", "device": info.st_dev, "inode": info.st_ino, "offset": info.st_size}
    except OSError as exc:
        return {"status": "unavailable_at_arm", "error_type": type(exc).__name__}


def opening_log_window(path: Path, anchor: dict, *, start: datetime, observed: datetime,
                       markets, visible: dict) -> tuple[dict, dict, dict, dict]:
    """Read at most the bounded append range, preserving first native publication.

    No reads occur in the live browser loop. A moved/truncated source or an
    incomplete bounded range is reported as a measurement gap, never widened
    to a full-history scan. Keep only seven first rows and exact visible keys.
    """
    audit = {"status": anchor["status"], "bytes_read": 0, "malformed_rows": 0}
    first, matched, failed = {}, {}, {}
    if anchor["status"] != "armed":
        return first, matched, failed, audit
    try:
        with path.open("rb") as stream:
            info = os.fstat(stream.fileno())
            offset = anchor["offset"]
            if ((info.st_dev, info.st_ino) != (anchor["device"], anchor["inode"]) or info.st_size < offset):
                audit["status"] = "journal_generation_changed"
                return first, matched, failed, audit
            available = info.st_size - offset
            stream.seek(offset)
            raw = stream.read(min(available, MAX_OPENING_WINDOW_BYTES))
            final = path.stat()
            if (final.st_dev, final.st_ino) != (info.st_dev, info.st_ino) or final.st_size < info.st_size:
                audit["status"] = "journal_generation_changed"
                return first, matched, failed, audit
    except OSError as exc:
        audit.update(status="journal_read_failed", error_type=type(exc).__name__)
        return first, matched, failed, audit

    audit.update(bytes_available=available, bytes_read=len(raw), status=(
        "bounded_window_exceeded" if available > MAX_OPENING_WINDOW_BYTES else
        "short_read" if len(raw) != available else "partial_terminal_record" if raw and not raw.endswith(b"\n") else "read"))
    # Parse only seal-terminated records: writer append can coincide with the
    # observer. Do not call a torn final line either malformed or successful.
    from io import BytesIO
    from stockagent.live.public_dashboards import public_paper_signal_key

    session = start.date().isoformat()
    for line in BytesIO(raw):
        if not line.endswith(b"\n"):
            break
        try:
            row = json.loads(line)
            if not isinstance(row, dict):
                raise ValueError("not a journal row")
        except (UnicodeError, ValueError):
            audit["malformed_rows"] += 1
            continue
        market = row.get("market")
        if not isinstance(market, str) or market not in markets or row.get("session_date") != session:
            continue
        recorded = _clock(row.get("recorded_at"))
        if recorded is None or not start <= recorded <= observed:
            continue
        is_attempt = (row.get("source") == "discord_scheduled_signal"
                      and row.get("schedule_key") == f"{session}:{market}"
                      and _clock(row.get("gate_at")) == start)
        if row.get("status") == "failed" and is_attempt:
            previous = failed.get(market)
            if previous is None or recorded > _clock(previous["recorded_at"]):
                # Do not republish raw error messages, source URLs or payloads.
                failed[market] = {key: row.get(key) for key in (
                    "recorded_at", "failure_stage", "error_type", "error_code")}
            continue
        if not ((row.get("status") == "ready" and is_attempt and row.get("simulation_only") is True)
                or row.get("event") == "opening_signal_revision"):
            continue
        ready, committed = (_clock(row.get(key)) for key in ("signal_ready_at", "artifact_published_at"))
        key = public_paper_signal_key(row)
        if key is None or ready is None or committed is None or not start <= ready <= committed <= recorded:
            continue
        normalized = {"key": key, "row": row, "is_attempt": is_attempt}
        if market not in first or committed < _clock(first[market]["row"]["artifact_published_at"]):
            first[market] = normalized
        web = visible.get(market, {})
        if key == web.get("key") and ready == _clock(web.get("signal_ready_at")):
            # Prefer the original dispatch evidence over an appendix for the
            # same identity; this case can occur after a retry or restart.
            prior = matched.get(market)
            if (prior is None or is_attempt and not prior["is_attempt"] or
                    is_attempt == prior["is_attempt"] and committed < _clock(prior["row"]["artifact_published_at"])):
                matched[market] = normalized
    return first, matched, failed, audit


def opening_revision_summary_path(market: str, signal_id: str, session: str) -> Path | None:
    # A progressive revision uses the engine's native
    # <market>-<aware asof>-<stamp>-<nonce> id and <asof>/<id> artifact layout.
    # Never search directories to guess a match when the layout is unknown.
    if (not signal_id.startswith(market + "-") or Path(signal_id).name != signal_id or "\\" in signal_id):
        return None
    pieces = signal_id[len(market) + 1:].rsplit("-", 2)
    if len(pieces) != 3:
        return None
    asof, stamp, nonce = pieces
    decision = _clock(asof)
    if (decision is None or decision.date().isoformat() != session or not re.fullmatch(r"[0-9]{6}", stamp)
            or not re.fullmatch(r"[0-9a-f]{6}", nonce)):
        return None
    return Path(asof) / signal_id / "summary.json"


def opening_revision_summaries(repo: Path, matched: dict) -> dict:
    """Recover an exact visible revision's native quote/write clocks, if needed."""
    revisions = {market: match["row"] for market, match in matched.items() if not match["is_attempt"]}
    if not revisions:
        return {}
    from stockagent.live.market_config import load_market_configs, resolved_live_output_dir
    from stockagent.live.tw_day_trade_daily_references import read_bounded_object

    configs = load_market_configs(repo / "services/discord_bot/markets")
    found = {}
    for market, row in revisions.items():
        key = row["signal_id"]
        relative = opening_revision_summary_path(market, key, row["session_date"])
        if relative is None:
            continue
        try:
            root = (repo / resolved_live_output_dir(configs[market])).resolve(strict=True)
            path = (root / relative).resolve(strict=True)
            if path != root / relative:
                continue
            summary = read_bounded_object(path, 16 * 1024 * 1024)
            if (summary.get("signal_id") != key or summary.get("market") != market
                    or _clock(summary.get("signal_ready_at")) != _clock(row["signal_ready_at"])
                    or str(summary.get("asof_date") or "")[:10] != row["session_date"]
                    or summary.get("day_trade_model_observation") != "session_open"
                    or summary.get("execution_mode") != "tw_day_trade"):
                continue
            found[market] = {field: summary.get(field) for field in (
                "price_response_received_at", "price_receipt_timing", "execution_pointer_written_at")}
        except (OSError, KeyError, TypeError, ValueError):
            continue
    return found


def opening_stage(starts_at, observed_mode, matched, *, summary=None):
    """Separate executable-pointer write, observed coverage and actual input dispatch."""
    web = observed_mode or {}
    exact = matched["row"] if matched else {}
    ready = _clock(web.get("signal_ready_at"))
    visible = _clock(web.get("browser_painted_at"))
    api_clock = _clock(web.get("published_at"))
    committed = _clock(exact.get("artifact_published_at"))
    summary = summary or {}
    durable = _clock(summary.get("execution_pointer_written_at"))
    if durable and ready and durable < ready:
        durable = None
    dispatch = (_clock(exact.get("input_result_ready_at"))
                if exact.get("input_dispatch_clock_contract") == INPUT_DISPATCH_CONTRACT else None)
    if dispatch is not None and (ready is None or not starts_at <= dispatch <= ready):
        dispatch = None
    receipt = exact.get("price_receipt_timing") or summary.get("price_receipt_timing")
    if not isinstance(receipt, dict):
        receipt = {}
    quality = receipt.get("quality")
    cover = _clock(receipt.get("coverage_receipt_at")) if quality in {"observed", "observed_reused_snapshot"} else None
    if cover is not None and (ready is None or not starts_at <= cover <= ready):
        cover = None
    received = _clock(exact.get("price_response_received_at") or summary.get("price_response_received_at"))
    if received is not None and (ready is None or not starts_at <= received <= ready):
        received = None
    publish = durable or committed or api_clock
    data_ready = max((clock for clock in (dispatch, cover, received) if clock is not None), default=None)
    state = ("native_input_receipt_unavailable" if not exact else
             "browser_preceded_durability_observation" if visible and publish and visible < publish else
             "quote_snapshot_only_no_input_dispatch" if dispatch is None and received is not None else
             "coverage_only_no_input_dispatch" if dispatch is None and cover is not None else
             "input_ready_clock_unavailable" if dispatch is None else "measured")
    output = {"state": state,
        "input_ready_basis": (
            "native_model_input_dispatch_and_final_quote_snapshot" if dispatch and received else
            "native_input_dispatch_and_same_version_price_coverage" if dispatch and cover else
            "native_model_input_dispatch" if dispatch else "local_quote_snapshot_only" if received else
            "price_coverage_only" if cover else None),
        "data_ready_at": data_ready.isoformat() if data_ready else None,
        "input_dispatch_ready_at": dispatch.isoformat() if dispatch else None,
        "quote_snapshot_ready_at": received.isoformat() if received else None,
        "price_coverage_ready_at": cover.isoformat() if cover else None, "price_coverage_quality": quality,
        "price_coverage": {key: receipt.get(key) for key in ("required_count", "timestamped_count", "resolved_input_count")},
        "publication_clock_basis": ("exact_revision_pointer_write_clock" if durable else
                                    "native_revision_artifact_clock" if committed and exact.get("event") else
                                    "native_attempt_pointer_write_clock" if committed else "dto_artifact_clock_only"),
        "published_at": publish.isoformat() if publish else None,
        "data_ready_to_published_ms": milliseconds(publish, data_ready) if data_ready and publish else None,
        "published_to_visible_ms": milliseconds(visible, publish) if visible and publish and visible >= publish else None,
        "data_ready_to_visible_ms": milliseconds(visible, data_ready) if data_ready and visible else None,
        "data_ready_to_signal_ready_ms": milliseconds(ready, data_ready) if ready and data_ready else None,
        "signal_ready_to_published_ms": milliseconds(publish, ready) if publish and ready else None,
        "dto_clock_to_native_publish_ms": milliseconds(publish, api_clock) if (committed or durable) and api_clock else None}
    stages = _mapping(exact.get("stages"))
    live = _mapping(exact.get("live_latency"))
    output["artifact_write_spans"] = exact.get("artifact_write_spans") or live.get("artifact_write_spans")
    output["factorized_exact_forward_cache"] = (
        exact.get("factorized_exact_forward_cache") or live.get("factorized_exact_forward_cache"))
    # These native subspans can overlap. Retain their own clocks for root
    # cause attribution; do not add them up as another end-to-end metric.
    output["native_subspans_ms"] = {label: value for label, value in (
        ("model_queue", exact.get("model_queue_ms", stages.get("model_lock_queue_ms"))),
        ("pre_inference_prepare", live.get("pre_inference_prepare_ms", stages.get("signal_pre_inference_prepare_ms"))),
        ("model_inference", live.get("model_inference_ms", stages.get("model_inference_ms"))),
        ("post_inference_format", live.get("post_inference_format_ms", stages.get("signal_post_inference_format_ms"))),
        ("artifact_publish", live.get("artifact_publish_ms", stages.get("artifact_publish_ms"))),
    ) if isinstance(value, (int, float)) and not isinstance(value, bool) and math.isfinite(value) and value >= 0}
    if visible and publish and visible < publish:
        output["browser_lead_over_durability_ms"] = milliseconds(publish, visible)
    return output


def reference_stage(mode, *, phase, phase_start, close_panels):
    """The two non-executable heads already include the accepted source clock."""
    source, ready, published, visible = (through_clock(mode[field]) for field in (
        "source_accepted_at", "signal_ready_at", "published_at", "browser_painted_at"))
    data = source if phase in ("preopen","futures_preopen") else close_panels.get(source.isoformat())
    if data and not source <= data <= ready:
        data = None
    gated = max(phase_start, data) if data else None
    return {"state": "measured" if data else "close_panel_ready_clock_unverified",
        "input_ready_basis": ("08:30_model_safe_source_acceptance" if phase == "preopen"
                              else "accepted_cash_inputs_and_sealed_physical_futures_cut" if phase == "futures_preopen"
                              else "canonical_completed_panel_acceptance" if data else None),
        "official_source_clock": source.isoformat(), "data_ready_at": data.isoformat() if data else None,
        "published_at": published.isoformat(), "official_source_to_published_ms": milliseconds(published, source),
        "official_source_to_panel_ready_ms": milliseconds(data, source) if data else None,
        "data_ready_to_published_ms": milliseconds(published, data) if data else None,
        "data_ready_to_signal_ready_ms": milliseconds(ready, data) if data else None,
        "signal_ready_to_published_ms": milliseconds(published, ready),
        "published_to_visible_ms": milliseconds(visible, published),
        "data_ready_to_visible_ms": milliseconds(visible, data) if data else None,
        "intentional_wait_for_phase_ms": milliseconds(gated, data) if gated else None,
        "admission_to_publication_ms": milliseconds(published, gated) if gated else None}


class ReferenceSourceWitness:
    """Observe the actual close panel gate before a repeated readback replaces it."""

    def __init__(self, repo: Path, date: str, phase: str):
        base = repo / "artifacts/data_refresh/tw_public"
        self.paths = ((base / "completed_session/latest.json",) if phase == "close" else (
            base / "0830/latest.json", base / "0830/accepted.json"))
        self.phase = phase
        self.session = date
        self.seen = {}
        self.close_panels = {}
        self.latest_same_session = {}

    def observe(self, now: datetime):
        for path in self.paths:
            try:
                info = path.stat()
                signature = (info.st_dev, info.st_ino, info.st_size, info.st_mtime_ns, info.st_ctime_ns)
                if self.seen.get(path) == signature:
                    continue
                with path.open("rb") as stream:
                    raw = stream.read(1024 * 1024 + 1)
                    actual = os.fstat(stream.fileno())
                if (actual.st_dev, actual.st_ino, actual.st_size, actual.st_mtime_ns, actual.st_ctime_ns) != signature:
                    continue
                if len(raw) > 1024 * 1024:
                    continue
                value = json.loads(raw)
            except (OSError, UnicodeError, ValueError):
                continue
            if not isinstance(value, dict):
                continue
            completed = _clock(value.get("completed_at_taipei"))
            # A receipt may have been replaced between this poll's clock and
            # the open. Retry the generation next tick rather than losing it.
            if completed and completed > now:
                continue
            self.seen[path] = signature
            if self.phase == "close":
                if value.get("expected_date") != self.session:
                    continue
                accepted = (value.get("status") == "ok" and value.get("price_anchor") == "official_session_close"
                            and _mapping(value.get("after")).get("current") is True)
                started = _clock(value.get("source_publication_completed_at_taipei"))
            else:
                # An old day's 08:30 receipt never counts as today's data.
                start = _clock(value.get("started_at_taipei"))
                if start is None or start.date().isoformat() != self.session:
                    continue
                accepted = (value.get("schema_version") == 3 and value.get("status") == "ok"
                            and _mapping(value.get("audit")).get("model_safe") is True
                            and _mapping(value.get("derived_data_status_final")).get("current") is True)
                started = start
            if accepted and not (started and completed and started <= completed <= now
                                 and completed.date().isoformat() == self.session):
                accepted = False
            self.latest_same_session[path.name] = {"accepted": accepted, "status": value.get("status"),
                "completed_at": completed.isoformat() if completed else None}
            if self.phase == "close" and accepted and started.date().isoformat() == self.session:
                key = started.isoformat()
                # Same source gen may be read back many times. More recent
                # validation must not erase an earlier original ready clock.
                self.close_panels[key] = min(completed, self.close_panels.get(key, completed))
                if len(self.close_panels) > 32:
                    self.close_panels.pop(next(iter(self.close_panels)))


def native_reference_heads(repo: Path, phase: str, session: str, markets, observed: datetime) -> dict:
    """Independently read a small, currently committed native phase per mode."""
    from stockagent.live.market_config import load_market_configs, resolved_live_output_dir
    from stockagent.live.public_dashboards import public_paper_signal_key
    from stockagent.live.tw_day_trade_daily_references import REFERENCE_HEADS, read_committed_reference, read_bounded_object

    configs = load_market_configs(repo / "services/discord_bot/markets")
    results = {}
    for market in sorted(markets):
        try:
            cfg = configs[market]
            path = repo / resolved_live_output_dir(cfg)
            generation, summary_path, _, summary = read_committed_reference(path, market=market, phase=phase)
            if generation.session_date != session:
                results[market] = {"status": "previous_session", "reference_date": generation.session_date}
                continue
            pointer = read_bounded_object(path / REFERENCE_HEADS[phase], 64 * 1024)
            published = _clock(pointer["reference_evidence"]["published_at"])
            if (published is None or published > observed or pointer["signal_id"] != summary_path.parent.name
                    or pointer["signal_ready_at"] != summary["signal_ready_at"]):
                results[market] = {"status": "changed_or_invalid_clock"}
                continue
            public_key = public_paper_signal_key({"market": market,
                "session_date": through_clock(summary["signal_ready_at"]).date().isoformat(),
                "signal_id": pointer["signal_id"]})
            latency = _mapping(summary.get("live_latency"))
            results[market] = {"status": "published", "key": public_key, "published_at": published.isoformat(),
                "official_source_clock": generation.source_ready_at,
                "native_subspans_ms": {key: latency[key] for key in ("model_inference_ms",
                    "post_inference_format_ms", "artifact_publish_ms")
                    if type(latency.get(key)) in (int, float) and math.isfinite(latency[key]) and latency[key] >= 0},
                "artifact_write_spans": latency.get("artifact_write_spans")}
        except (OSError, KeyError, TypeError, ValueError) as exc:
            results[market] = {"status": "head_unavailable_or_unverified", "error_type": type(exc).__name__}
    return results
