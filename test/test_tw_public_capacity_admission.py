from datetime import datetime, timedelta
from pathlib import Path
import argparse
import json

import pytest

from stockagent.live.tw_public_capacity_admission import (
    publication_capacity_deferral,
    read_capacity_deferral,
)


AT = datetime.fromisoformat("2026-12-03T07:25:00+08:00")
GIB = 1024**3
SHORT = {"state": "deferred", "reason": "physical_backing_reserve",
         "physical_free_bytes": 24*GIB, "available_bytes": 235*GIB, "required_bytes": 64*GIB}


def test_wsl_guest_headroom_does_not_override_windows_backing_capacity():
    proof = publication_capacity_deferral(Path("/canonical/data"), observed=AT, probe=lambda _: SHORT)
    assert proof["free_bytes"] == 24*GIB and proof["required_bytes"] == 64*GIB
    assert proof["publication_attempted"] is False and proof["provider_calls"] == 0
    gate = {"status": "waiting_publication_capacity", "publication_capacity": proof}
    assert read_capacity_deferral(gate, observed=AT) == proof
    assert read_capacity_deferral(gate, observed=AT-timedelta(seconds=1)) is None
    assert read_capacity_deferral(gate, observed=AT+timedelta(days=1)) is None


@pytest.mark.parametrize("changed", [
    {"state": "admitted"},
    {"reason": "physical_backing_headroom_unconfirmed"},
    {"physical_free_bytes": True},
    {"physical_free_bytes": 64*GIB},
    {"required_bytes": None},
    {"reason": ["physical_backing_reserve"]},
])
def test_unknown_recovered_and_invalid_samples_are_not_treated_as_known_blockers(changed):
    assert publication_capacity_deferral(
        Path("/canonical/data"), observed=AT, probe=lambda _: {**SHORT, **changed},
    ) is None


def test_filesystem_shortage_uses_guest_value_instead_of_backing_value():
    proof = publication_capacity_deferral(
        Path("/canonical/data"), observed=AT,
        probe=lambda _: {**SHORT, "reason": "filesystem_reserve", "available_bytes": 17*GIB},
    )
    assert proof["free_bytes"] == 17*GIB
    assert proof["state"] == "deferred"


def test_scheduled_owner_does_not_run_downloader_or_overwrite_last_accepted(tmp_path, monkeypatch):
    from scripts import run_tw_public_0830_check as owner

    config = tmp_path / "mode.yaml"
    config.touch()
    live = tmp_path / "live"
    live.mkdir()
    receipt = tmp_path / "latest.json"
    accepted = tmp_path / "accepted.json"
    accepted.write_bytes(b'{"status":"ok","last_known":true}')
    monkeypatch.setattr(owner, "parse_args", lambda: argparse.Namespace(
        config=config, live_root=live, receipt=receipt,
        publication_receipt=tmp_path/"publication.json", eligibility_receipt=tmp_path/"eligible.json",
        event_receipt=tmp_path/"events.json", audit_root=tmp_path/"audit",
        event_settle_seconds=0, force=False,
    ))
    monkeypatch.setattr(owner, "_session_contract", lambda at: ("open", "verified", ("one",)))
    monkeypatch.setattr(owner, "_latest_completed_taiex_session", lambda *a, **k: "2026-12-02")
    monkeypatch.setattr(owner, "_try_reuse_accepted_preopen", lambda **kw: None)
    monkeypatch.setattr(owner, "publication_capacity_deferral", lambda root, *, observed:
                        publication_capacity_deferral(root, observed=observed, probe=lambda _: SHORT))

    def unexpected(*args, **kwargs):
        pytest.fail("a capacity-blocked owner must not start a download, wait on sources or rebuild")

    monkeypatch.setattr(owner, "refresh_command", unexpected)
    monkeypatch.setattr(owner, "_wait_for_event_monitor", unexpected)
    assert owner.main() == 0  # intentional wait; systemd must not restart on failure
    result = json.loads(receipt.read_bytes())
    assert result["status"] == "waiting_publication_capacity"
    assert result["acceptance"]["live_root_receipt_fresh"] is False
    assert result["publication_capacity"]["provider_calls"] == 0
    assert accepted.read_bytes() == b'{"status":"ok","last_known":true}'
    assert json.loads(next((tmp_path/"runs").glob("*.json")).read_bytes()) == result


def _pending_exact_rule_pair(live):
    return {"status": "waiting_source", "minimum_acceptable_rule_date": "2026-12-03",
            "observed_rule_date": "2026-12-03", "live_root": str(live),
            "updated_at": "2026-12-03T08:28:00+08:00",
            "first_twse_observed_at": "2026-12-03T08:27:58+08:00",
            "first_tpex_observed_at": "2026-12-03T08:27:59+08:00",
            "both_sources_observed_at": "2026-12-03T08:27:59+08:00"}


@pytest.mark.parametrize("changed,now", [
    ({"status": "ok"}, "08:30:00"),
    ({"observed_rule_date": "2026-12-02"}, "08:30:00"),
    ({"live_root": "/other"}, "08:30:00"),
    ({"first_tpex_observed_at": None}, "08:30:00"),
    ({"updated_at": "2026-12-03T08:28:00"}, "08:30:00"),
    ({"updated_at": "2026-12-03T08:31:00+08:00"}, "08:30:00"),
    ({}, "08:45:00"),
    ({"updated_at": "2026-12-03T09:14:59+08:00"}, "09:15:00"),
])
def test_unverified_stale_or_expired_pair_does_not_reserve_writer(changed, now, tmp_path):
    from scripts import run_tw_public_0830_check as owner

    assert owner._pending_exact_eligibility_for_bulk(
        {**_pending_exact_rule_pair(tmp_path), **changed}, live_root=tmp_path,
        observed=datetime.fromisoformat(f"2026-12-03T{now}+08:00"),
    ) is None


def test_scheduled_bulk_yields_to_published_unwritten_exact_pair(tmp_path, monkeypatch):
    from scripts import run_tw_public_0830_check as owner

    class AtOpening(datetime):
        @classmethod
        def now(cls, tz=None):
            return cls.fromisoformat("2026-12-03T08:30:00+08:00")

    config = tmp_path / "mode.yaml"
    config.touch()
    live = tmp_path / "live"
    live.mkdir()
    receipt = tmp_path / "latest.json"
    eligible = tmp_path / "eligibility.json"
    eligible.write_text(json.dumps(_pending_exact_rule_pair(live)), encoding="utf-8")
    monkeypatch.setattr(owner, "datetime", AtOpening)
    monkeypatch.setattr(owner, "parse_args", lambda: argparse.Namespace(
        config=config, live_root=live, receipt=receipt, publication_receipt=tmp_path/"publication.json",
        eligibility_receipt=eligible, event_receipt=tmp_path/"events.json", audit_root=tmp_path/"audit",
        event_settle_seconds=0, force=False,
    ))
    monkeypatch.setattr(owner, "_session_contract", lambda at: ("open", "verified", ("one",)))
    monkeypatch.setattr(owner, "_latest_completed_taiex_session", lambda *a, **k: "2026-12-02")
    monkeypatch.setattr(owner, "_try_reuse_accepted_preopen", lambda **kw: None)

    def unexpected(*_args, **_kwargs):
        pytest.fail("the broad refresh must not begin while the accepted rule pair is waiting to write")

    monkeypatch.setattr(owner, "publication_capacity_deferral", unexpected)
    monkeypatch.setattr(owner, "refresh_command", unexpected)
    assert owner.main() == 0
    result = json.loads(receipt.read_bytes())
    assert result["status"] == "waiting_exact_session_eligibility"
    assert (result["exact_session_eligibility"]["broad_refresh_attempted"] is False
            and result["acceptance"]["same_session_eligibility"] is False)
