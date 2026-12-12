from datetime import UTC, date, datetime, timedelta
import json

import pandas as pd
import pytest

from scripts import download_finlab_history, download_finlab_intraday
from stockagent.data.finlab_acquisition_contract import safe_stem
from stockagent.data.finlab_plan_access import (
    CATALOG_CONTRACT, PAID_CAPTURE_CONTRACT, FreePlanScopeLimited, account_plan_kind, general_selection_scope,
)


NOW = datetime(2026, 11, 25, 15, tzinfo=UTC)
CAPPED = "price:收盤價"
OPEN = "us_price:close"
RESTRICTED = "cb_price:收盤價"


def _catalog(root):
    path = root / "catalog/plan_access.json"
    path.parent.mkdir(parents=True)
    path.write_text(json.dumps({
        "contract": CATALOG_CONTRACT, "observed_at_utc": NOW.isoformat(),
        "markets": {
            "tw": [
                {"dataset": CAPPED, "auth": "free", "free_until": "2023-12-31", "requires_date_range": False},
                {"dataset": RESTRICTED, "auth": "vip", "requires_date_range": False},
                {"dataset": "tw_minute:2330", "auth": "vip", "requires_date_range": True},
            ],
            "us": [{"dataset": OPEN, "auth": "free", "requires_date_range": False}],
        },
    }))


def _sample(*, role="free", limit=500):
    return {"observed_at_utc": NOW.isoformat(), "role_observed_at_utc": NOW.isoformat(),
            "account_role": role, "limit_mb": limit}


def test_fresh_account_plan_needs_consistent_entitlement():
    assert account_plan_kind(_sample(), NOW) == "free"
    assert account_plan_kind(_sample(role="vip_m", limit=5_000), NOW) == "paid"
    assert account_plan_kind(_sample(role="free", limit=5_000), NOW) == "unknown"
    assert account_plan_kind(_sample(), NOW + timedelta(minutes=4)) == "unknown"


def test_free_open_market_stays_in_daily_scope_after_priority_expires(tmp_path):
    root = tmp_path / "data_finlab"
    _catalog(root)
    quota = tmp_path / "artifacts/live/finlab/quota_latest.json"
    quota.parent.mkdir(parents=True)
    quota.write_text(json.dumps(_sample()))
    scope, requests, _ = general_selection_scope(root, [CAPPED, RESTRICTED], NOW)
    assert scope == [CAPPED, RESTRICTED, OPEN]
    assert requests == {}
    assert download_finlab_history.sync_selection(
        scope, {}, root, now=NOW, refresh_days=1, retry_unavailable=False) == [CAPPED, OPEN]
    quota.write_text(json.dumps(_sample(role="vip_m", limit=5_000)))
    assert general_selection_scope(root, [CAPPED, RESTRICTED], NOW)[0] == [CAPPED, RESTRICTED]


def test_free_intraday_stops_before_session_access(tmp_path, monkeypatch):
    monkeypatch.setattr("stockagent.data.finlab_plan_access.account_plan", lambda *_: "free")
    monkeypatch.setattr(download_finlab_intraday, "credential_available",
                        lambda: pytest.fail("blocked range must not access credentials"))
    assert download_finlab_intraday.sync(tmp_path, start=date(2026, 6, 1), end=date(2026, 6, 2),
                                       limit=1, reserve_mb=0, now=NOW) == {
        "state": "free_plan_scope_limited", "provider_calls": 0,
    }


def test_paid_capture_only_dispatches_unacquired_entitled_keys(tmp_path, monkeypatch):
    root = tmp_path / "data_finlab"
    _catalog(root)
    quota = tmp_path / "artifacts/live/finlab/quota_latest.json"
    quota.parent.mkdir(parents=True)
    capture = root / "catalog/paid_capture.json"
    capture.write_text(json.dumps({"contract": PAID_CAPTURE_CONTRACT, "keys": [RESTRICTED]}))
    quota.write_text(json.dumps(_sample(role="vip_m", limit=5_000)))
    assert general_selection_scope(root, [CAPPED], NOW)[0] == [CAPPED, RESTRICTED]
    monkeypatch.setattr(download_finlab_history, "has_local_download",
                        lambda key, root: key == RESTRICTED)
    assert general_selection_scope(root, [CAPPED], NOW)[0] == [CAPPED]
    quota.write_text(json.dumps(_sample()))
    assert general_selection_scope(root, [CAPPED], NOW)[0] == [CAPPED, OPEN]


@pytest.mark.parametrize("sdk_role,last_date", [("free", "2025-01-01"), (None, "2023-12-29")])
def test_downgrade_during_request_preserves_original_receipt(tmp_path, monkeypatch, sdk_role, last_date):
    from finlab import data
    from scripts import finlab_incremental_refresh

    _catalog(tmp_path)
    head = tmp_path / "receipts" / f"{safe_stem(CAPPED)}.json"
    head.parent.mkdir()
    old = {"dataset": CAPPED, "last_non_null_source_index": "2026-11-25 00:00:00",
           "sha256": "a" * 64, "rows": 5}
    body = json.dumps(old).encode()
    head.write_bytes(body)
    frame = pd.DataFrame({"2330": [1.]}, index=pd.to_datetime([last_date]))
    monkeypatch.setattr(data, "get_role", lambda: sdk_role)
    monkeypatch.setattr(finlab_incremental_refresh, "checked_get", lambda *args, **kwargs: (frame, {}))
    with pytest.raises(FreePlanScopeLimited):
        download_finlab_history.fetch_one(CAPPED, tmp_path, refresh=True, incremental=True)
    assert head.read_bytes() == body
    assert not list((tmp_path / "datasets").iterdir())
