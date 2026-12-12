"""Non-executable, independently recoverable TW model reference heads."""
from __future__ import annotations

from dataclasses import asdict, dataclass, field
from collections.abc import Callable
from datetime import date, datetime, time
import hashlib
import json
import logging
from pathlib import Path
import re
from zoneinfo import ZoneInfo

from downloader.artifact_io import atomic_write_json
from stockagent.live.signal_artifacts import read_execution_weight_rows


TAIPEI = ZoneInfo("Asia/Taipei")
REFERENCE_HEADS = {
    "close": "latest_close_reference.json",
    "preopen": "latest_preopen_reference.json",
    "futures_preopen": "latest_futures_preopen_reference.json",
}
PREOPEN_START = time(8, 30)
# Preserve the 08:45 final-arm runway. This is not an opening inference budget.
PREOPEN_LAST_START = time(8, 42)
PREOPEN_COMMIT_END = time(8, 45)
CONTRACT = "tw_day_trade_daily_reference_v1"
LOG = logging.getLogger(__name__)


class PreparedReferencePending(RuntimeError):
    """A private reference is not admissible yet."""


class PreparedReferenceInputPending(PreparedReferencePending):
    """The native CPU checkpoint/panel attachment is missing or stale."""


def generation_digest(value) -> str:
    return hashlib.sha256(json.dumps(
        value, sort_keys=True, separators=(",", ":"), allow_nan=False,
    ).encode()).hexdigest()


def clock(value) -> datetime:
    if not isinstance(value, str):
        raise ValueError("missing reference clock")
    observed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if observed.utcoffset() is None:
        raise ValueError("reference clock has no timezone")
    return observed.astimezone(TAIPEI)


@dataclass(frozen=True)
class ReferenceGeneration:
    phase: str
    session_date: str
    price_date: str
    source_generation: str
    # A second read-through of the same input generation is not a new model job.
    source_ready_at: str = field(compare=False)
    input_generation: str | None = None

    def __post_init__(self):
        if self.phase not in REFERENCE_HEADS:
            raise ValueError("unknown reference phase")
        for value in (self.session_date, self.price_date):
            if date.fromisoformat(value).isoformat() != value:
                raise ValueError("invalid reference date")
        if not re.fullmatch(r"[a-f0-9]{64}", self.source_generation):
            raise ValueError("invalid reference generation")
        ready = clock(self.source_ready_at)
        if self.phase == "close":
            if (self.session_date != self.price_date
                    or ready < datetime.combine(date.fromisoformat(self.price_date), time(13, 30), TAIPEI)):
                raise ValueError("close reference requires an accepted completed session")
        elif not (self.price_date < self.session_date == ready.date().isoformat()):
            raise ValueError("preopen reference requires today's acceptance and a prior session price")
        if self.phase == "futures_preopen":
            from stockagent.live.tw_day_trade_futures_preview import OBSERVATION_END, futures_preview_window
            if (not isinstance(self.input_generation, str)
                    or not re.fullmatch(r"[a-f0-9]{64}", self.input_generation)
                    or not (OBSERVATION_END <= ready.time() and futures_preview_window(ready))):
                raise ValueError("futures preview requires a frozen same-session opening cut")
        elif self.input_generation is not None:
            raise ValueError("ordinary references cannot use a futures input generation")


def preopen_window(observed: datetime, *, admit: bool = True) -> bool:
    if observed.utcoffset() is None:
        raise ValueError("reference clock has no timezone")
    return PREOPEN_START <= observed.astimezone(TAIPEI).time() < (
        PREOPEN_LAST_START if admit else PREOPEN_COMMIT_END
    )


def read_bounded_object(path: Path, maximum_bytes: int) -> dict:
    with path.open("rb") as stream:
        raw = stream.read(maximum_bytes + 1)
    if len(raw) > maximum_bytes:
        raise ValueError("reference object is too large")
    value = json.loads(raw)
    if not isinstance(value, dict):
        raise ValueError("reference object is not a mapping")
    return value


def record_preopen_progress(root: Path, *, started: datetime, observed: datetime, modes: dict,
                            owner_run_id: str | None, stage: str) -> None:
    """Private diagnostics only. Never a source certificate, signal, order or fill.

    Keep the most recent actual attempt plus first/last sightings of each bounded
    reason for this session. A later retry must not erase why an earlier pass
    could not publish. Disk pressure on diagnostics must not block inference.
    """
    if not preopen_window(started, admit=False) or observed.utcoffset() is None:
        return
    session = started.astimezone(TAIPEI).date().isoformat()
    path = root / "artifacts/discord_bot/reference_progress" / session / "preopen.json"
    contract = "tw_preopen_native_attempt_progress_v1"
    try:
        try:
            old = read_bounded_object(path, 256 * 1024)
        except (FileNotFoundError, ValueError, UnicodeError):
            old = {}
        prior = old.get("reason_history") if (old.get("contract") == contract
                and old.get("session_date") == session) else None
        history = dict(prior) if isinstance(prior, dict) else {}
        for market, row in modes.items():
            if row["state"] == "not_attempted":
                continue
            before = history.get(market)
            reasons = dict(before) if isinstance(before, dict) else {}
            reason = row["state"]
            previous = reasons.get(reason)
            first = previous.get("first_at") if isinstance(previous, dict) else None
            reasons[reason] = {"first_at": first or row["at"], "last_at": row["at"]}
            history[market] = reasons
        atomic_write_json(path, {"contract": contract, "session_date": session, "phase": "preopen",
            "scope": "native_reference_attempts_not_publication_or_execution_proof",
            "started_at": started.isoformat(), "updated_at": observed.isoformat(), "stage": stage,
            "owner_run_id": owner_run_id, "modes": modes, "reason_history": history},
            compact=True, durable=False)
    except (OSError, TypeError, ValueError):
        LOG.warning("cannot record private 08:30 attempt progress", exc_info=True)


def validate_reference(pointer: dict, summary: dict, *, phase: str) -> ReferenceGeneration:
    from stockagent.live.signal_artifacts import signal_publication_pointer

    evidence = pointer.get("reference_evidence")
    if not isinstance(evidence, dict) or evidence.get("contract") != CONTRACT:
        raise ValueError("uncertified reference head")
    try:
        generation = ReferenceGeneration(**{name: evidence[name] for name in (
            "phase", "session_date", "price_date", "source_generation", "source_ready_at",
        )}, input_generation=evidence.get("input_generation"))
    except (KeyError, TypeError) as exc:
        raise ValueError("malformed reference evidence") from exc
    price_contract = summary.get("signal_price_contract")
    if (generation.phase != phase
            or summary.get("execution_mode") != "tw_day_trade"
            or summary.get("day_trade_model_observation") != "session_open"
            or summary.get("execution_preview_only") is not True
            or summary.get("price_source") != "panel_close"
            or str(summary.get("price_data_date") or "")[:10] != generation.price_date
            or summary.get("postclose_fast_preview")
            or summary.get("simulation_replay")
            or summary.get("counterfactual_signal_regeneration")
            or not isinstance(price_contract, dict)
            or price_contract.get("opening_execution_eligible") is not False
            or signal_publication_pointer(summary) != "latest_reference.json"):
        raise ValueError("reference must have the accepted completed-panel non-executable model contract")
    started = clock(summary.get("signal_started_at"))
    ready = clock(summary.get("signal_ready_at"))
    artifact = clock(summary.get("artifact_published_at"))
    published = clock(evidence.get("published_at"))
    if not (clock(generation.source_ready_at) <= started <= ready <= artifact <= published):
        raise ValueError("invalid source/inference/publication ordering")
    if phase == "preopen" and not (
        started.date().isoformat() == generation.session_date == published.date().isoformat()
        and preopen_window(started, admit=False)
        and preopen_window(published, admit=False)
    ):
        raise ValueError("preopen calculation outside the accepted window")
    if phase == "futures_preopen":
        from stockagent.live.tw_day_trade_futures_preview import (
            CONTRACT as FUTURES_CONTRACT, MAX_REFERENCE_SYMBOLS, futures_preview_window,
        )
        futures = summary.get("futures_preview")
        if (not isinstance(futures, dict)
                or futures.get("contract") != FUTURES_CONTRACT
                or futures.get("input_generation") != generation.input_generation
                or not (type(futures.get("used_count")) is int and type(futures.get("observed_count")) is int
                        and type(futures.get("subscription_count")) is int
                        and 0 < futures["used_count"] <= futures["observed_count"]
                        <= futures["subscription_count"] <= MAX_REFERENCE_SYMBOLS)
                or not (started.date().isoformat() == generation.session_date == published.date().isoformat()
                        and futures_preview_window(started)
                        and futures_preview_window(published, admit=False))):
            raise ValueError("futures preview has no admissible opening observation")
    elif "futures_preview" in summary:
        raise ValueError("futures preview may only use its own non-executable head")
    return generation


def read_committed_reference(root: Path, *, market: str, phase: str):
    """Read compact artifacts only, never scan history or trust a head alone."""
    head = root / REFERENCE_HEADS[phase]
    pointer = read_bounded_object(head, 64 * 1024)
    signal_id = pointer.get("signal_id")
    if (pointer.get("schema_version") != 2 or pointer.get("market") != market
            or not isinstance(signal_id, str) or not signal_id
            or Path(signal_id).name != signal_id or signal_id in {".", ".."}):
        raise ValueError("reference head identity mismatch")
    summary_path = Path(pointer["summary_path"]).resolve(strict=True)
    weights_path = Path(pointer["execution_weights_path"]).resolve(strict=True)
    if (not summary_path.is_relative_to(root.resolve()) or summary_path.name != "summary.json"
            or summary_path.parent.name != signal_id or weights_path.parent != summary_path.parent
            or weights_path.name != "execution_weights.json"
            or weights_path.stat().st_size > 16 * 1024 * 1024):
        raise ValueError("reference members outside configured root")
    summary = read_bounded_object(summary_path, 16 * 1024 * 1024)
    if (summary.get("market") != market or summary.get("signal_id") != signal_id
            or any(pointer[key] != summary[key] for key in ("signal_ready_at", "artifact_published_at"))):
        raise ValueError("reference member identity mismatch")
    generation = validate_reference(pointer, summary, phase=phase)
    read_execution_weight_rows(weights_path, market=market, signal_id=signal_id)
    if read_bounded_object(head, 64 * 1024) != pointer:
        raise ValueError("reference head changed during readback")
    return generation, summary_path, weights_path, summary


def publish_reference(root: Path, *, market: str, generation: ReferenceGeneration,
                      summary_path: Path, observed_at: datetime,
                      after_commit: Callable[[dict], None] | None = None) -> bool:
    """Commit only a completed candidate. An old writer cannot roll it back.

    Caller holds the canonical source read lease and rechecks its admission
    before this commit. This function never writes the execution/manual heads.
    """
    from stockagent.live.signal_artifacts import signal_publication_lease

    head = root / REFERENCE_HEADS[generation.phase]
    summary_path = summary_path.resolve(strict=True)
    weights_path = (summary_path.parent / "execution_weights.json").resolve(strict=True)
    if (summary_path.name != "summary.json" or not summary_path.is_relative_to(root.resolve())
            or weights_path.parent != summary_path.parent
            or weights_path.name != "execution_weights.json"
            or weights_path.stat().st_size > 16 * 1024 * 1024):
        raise ValueError("reference candidate outside configured root")
    summary = read_bounded_object(summary_path, 16 * 1024 * 1024)
    signal_id = summary_path.parent.name
    if (summary.get("signal_id") != signal_id or summary.get("market") != market
            or observed_at.utcoffset() is None):
        raise ValueError("reference candidate identity mismatch")
    read_execution_weight_rows(weights_path, market=market, signal_id=signal_id)
    evidence = asdict(generation)
    if generation.input_generation is None:
        evidence.pop("input_generation")
    pointer = {
        "schema_version": 2, "market": market, "signal_id": signal_id,
        "signal_ready_at": summary["signal_ready_at"],
        "artifact_published_at": summary["artifact_published_at"],
        "summary_path": str(summary_path), "execution_weights_path": str(weights_path),
        "reference_evidence": {"contract": CONTRACT, **evidence,
                               "published_at": observed_at.isoformat()},
    }
    validate_reference(pointer, summary, phase=generation.phase)
    with signal_publication_lease(root):
        try:
            prior, prior_artifact, _, prior_summary = read_committed_reference(
                root, market=market, phase=generation.phase)
        except (OSError, KeyError, TypeError, ValueError):
            pass
        else:
            # Same certified generation committed by a previous invocation,
            # or a writer which already published a strictly newer result.
            same_inputs = prior == generation and all(
                prior_summary.get(key) == summary.get(key) for key in (
                    "checkpoint_fingerprint", "completed_panel_source_fingerprint",
                )
            )
            if (same_inputs or prior.session_date > generation.session_date
                    or (prior.session_date == generation.session_date and
                        clock(prior_summary["signal_ready_at"]) >= clock(summary["signal_ready_at"]))):
                return False
            if after_commit is not None:
                # A process can exit between the successful head replace and
                # its evidence callback. The validated old head is still here;
                # do not claim a private candidate was published by scanning it.
                try:
                    from .tw_signal_versions import index_committed_signal
                    old_pointer = read_bounded_object(head, 65536)
                    index_committed_signal(Path(__file__).resolve().parents[2], prior_summary,
                                           prior_artifact, generation.phase, old_pointer)
                except (OSError, TypeError, KeyError, ValueError):
                    LOG.exception("previous reference index unavailable: market=%s phase=%s",
                                  market, generation.phase)
        atomic_write_json(head, pointer, compact=True, durable=True)
    if after_commit is not None:
        # The reference is already committed. Optional evidence work must
        # not roll it back, delay the publication lease, or synthesize a retry.
        try:
            after_commit(pointer)
        except Exception:
            LOG.exception("post-commit reference evidence handoff failed: market=%s phase=%s",
                          market, generation.phase)
    return True
