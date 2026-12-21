from datetime import datetime, timezone, timedelta
import json
import pytest
from scripts.snapshot_data_refresh_services import _inference_summary


@pytest.mark.parametrize('case', ['ready', 'warming', 'mixed', 'stale', 'orders', 'hidden', 'bad', 'missing', 'link'])
def test_read_only_inference(tmp_path, case):
    now = datetime.now(timezone.utc)
    dest = tmp_path / 'service_data/discord_bot/service_status.json'
    legacy = tmp_path / 'artifacts'
    legacy.mkdir()
    (legacy / 'discord_bot').symlink_to(tmp_path / 'unrelated')
    dest.parent.mkdir(parents=True)
    warm = dict(run_id='SECRET', ready_count=8, market_count=8, status='ready')
    waits = {'SECRET': 'prior_execution_head', 'CONTROL': 'source_writer'}
    data = dict(service='stockagent-discord-bot', simulation_only=True, run_id='SECRET',
                production_order_possible=case == 'orders', updated_at=now.isoformat(),
                startup_inference_warmup=warm, opening_input_dispatch=dict(revision_waits=waits))
    if case == 'warming':
        warm.update(ready_count=5, status='running')
    if case == 'mixed':
        warm.update(run_id='other')
    if case == 'stale':
        data.update(updated_at=(now - timedelta(seconds=91)).isoformat())
    if case == 'bad':
        warm.update(ready_count=True)
    if case == 'hidden':
        waits['SECRET'] = 'CONTROL'
    if case == 'link':
        target = tmp_path / 'other'
        target.write_text(json.dumps(data))
        dest.symlink_to(target)
    elif case != 'missing':
        dest.write_text(json.dumps(data))
    out = _inference_summary(tmp_path, now)
    assert 'SECRET' not in str(out) and 'CONTROL' not in str(out)
    if case in ('ready', 'warming'):
        assert out == dict(state=case, observed=now.isoformat(), prior=1, writer=1,
                           warmed=warm['ready_count'], total=8)
    else:
        assert out['state'] == ('stale' if case == 'stale' else 'unconfirmed')
        assert 'warmed' not in out


@pytest.mark.parametrize("used,held,valid", [
    (0, 0, True), (1, 8, True), (8, 1, False), (True, 8, False), (0, 2**53, False),
    (-1, 8, False), (None, 0, False),
])
def test_allocator_never_blocks_or_exposes_private_state(tmp_path, used, held, valid):
    now = datetime.now(timezone.utc)
    dest = tmp_path / "service_data/discord_bot/service_status.json"
    dest.parent.mkdir(parents=True)
    data = dict(service="stockagent-discord-bot", simulation_only=True, run_id="test",
                production_order_possible=False, updated_at=now.isoformat(),
                startup_inference_warmup=dict(run_id="test", ready_count=8, market_count=8,
                                              status="ready"),
                opening_input_dispatch=dict(revision_waits={}),
                cuda_allocator=dict(status="available", error="PRIVATE", allocated_bytes=used,
                                    reserved_bytes=held))
    dest.write_text(json.dumps(data))
    out = _inference_summary(tmp_path, now)
    assert out["state"] == "ready" and "PRIVATE" not in str(out)
    assert out.get("gpu") == ({"allocated": used, "reserved": held} if valid else None)
