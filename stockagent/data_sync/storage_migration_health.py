"""Small, read-only checks of the owners and evidence of the local migration."""
from __future__ import annotations

from datetime import datetime, timezone
from pathlib import Path
import subprocess
import time
from zoneinfo import ZoneInfo

from stockagent.data_sync import local_migration_window as migration
from stockagent.data_sync.storage_automation import (
    bounded_receipt, failed_local_owners, source_observer_checkpoint, source_replication_pause_confirmed, systemd_observations,
)


CONTRACT = 'stockagent.storage_migration_health.v1'
MAX_SAMPLE_AGE = 180
D_CAPACITY_RECEIPT = Path('/var/lib/stockagent-cold-tiers/return-capacity.json')
PRESSURE_STATE = Path('/var/lib/stockagent-storage-pressure')
D_OWNER_LABELS = {
    'dataset_versions': '來源版本排程', 'public_publisher': '公開資料發布', 'private_publisher': '私有資料發布',
    'source_replication': '來源鏡像', 'catalog': '冷庫清冊', 'retirement_turn': '舊封包回收',
    'active_object_reader': '冷庫讀取', 'native_readback': 'D 槽讀回', 'prepared_writer': '已封裝資料提交',
    'windows_transport': 'Windows 傳輸',
}
DAEMONS = frozenset({
    'stockagent-e-workspace-mount', 'stockagent-service-layout',
    'stockagent-storage-lifecycle', 'stockagent-temporal',
    'stockagent-storage-monitor', 'stockagent-public-dashboards',
    'stockagent-monitor-source-events', 'stockagent-shioaji-top200',
    'stockagent-minute-source-handoff-boot', 'stockagent-workspace-source-handoff-boot',
})
TIMERS = frozenset(unit.removesuffix('.service') for unit in migration.UNITS) | {
    'stockagent-d-root-mount-repair', 'stockagent-storage-monitor-guardian',
    'stockagent-transport-relocation', 'stockagent-storage-pressure',
    'stockagent-workspace-source-handoff', 'stockagent-workspace-source-staging',
    'stockagent-workspace-seed-observation', 'stockagent-workspace-symlink-closure',
    'stockagent-wsl-retirement-queue', 'stockagent-enrolled-artifact-retirement',
    'stockagent-drive-migration-spool', 'stockagent-cold-tiers',
    'stockagent-foreign-head-handoff', 'stockagent-foreign-head-recovery',
    'stockagent-data-cache-gc', 'stockagent-data-refresh-status-snapshot',
    'stockagent-openbb-archive', 'stockagent-openbb-l1-compaction',
    'stockagent-remote-cold-artifact-ingress',
    'stockagent-registered-data-backfill', 'stockagent-tw-public-release-archives',
    'stockagent-tw-public-feature-reconcile',
    'stockagent-tw-public-official-catalogs',
    'stockagent-public-signal-shards', 'stockagent-discord-artifact-maintenance',
    'stockagent-crypto-training-refresh',
    'stockagent-artifact-dedup', 'stockagent-training-recipes',
    'stockagent-keyed-public-catalogs', 'stockagent-public-economic-history',
    'stockagent-taifex-rules', 'stockagent-training-history', 'stockagent-tw-research-stock-news-index',
}
OBSERVED = {'stockagent-boot-recovery-audit', 'stockagent-lifecycle-control-backup'}
ADDITIONAL_FAILURES = {
    'stockagent-tw-liquidation-index': '台股強制平倉研究資料更新',
    'stockagent-futures-clock-forward-close': '期貨研究收盤資料核對',
    'stockagent-public-nightly-acceptance': '公開面板夜間驗收',
    'stockagent-registered-data-daily': '登錄資料日更',
    'stockagent-registered-data-crypto-daily': '加密貨幣分鐘資料合成日線',
    'stockagent-openbb-public-priority': 'OpenBB 公開總經資料排程',
    'stockagent-registered-data-features': '登錄資料特徵回補',
    'stockagent-tw-day-trade-preopen-gate@futures': '台指期開盤資料門檻',
    'stockagent-tw-opening-browser': '台股開盤畫面驗收',
    'stockagent-tw-overnight-history': '隔夜研究歷史更新',
    'stockagent-tw-public-publication-sweep': '台股公開資料發布',
    'stockagent-tw-signal-phase-observer@close': '台股收盤訊號觀測',
    'stockagent-tw-signal-phase-observer@futures_preopen': '台指期盤前訊號觀測',
    'stockagent-tw-signal-phase-observer@opening': '台股開盤訊號觀測',
    'stockagent-tw-signal-phase-observer@preopen': '台股盤前訊號觀測',
    'stockagent-working-set-reader-offline-workset-overnight-research': '隔夜研究工作集讀取',
    'stockagent-futures-session-opportunity-delivery': '期貨研究產物交付',
    'stockagent-taifex-confirmed-dec09-recovery': '期交所 12/9 指定資料復原',
    'stockagent-tw-paper-independent-d-20261209-ram': '12/9 當沖帳本獨立還原（記憶體）',
    'stockagent-tw-paper-independent-d-20261209-sqlite': '12/9 當沖帳本獨立還原（SQLite）',
    'stockagent-tw-paper-same-commit-ram-scope-20261209': '12/9 固定帳本核對（記憶體）',
    'stockagent-tw-paper-same-commit-scope-20261209': '12/9 固定帳本核對',
}


def _on_demand_failure_labels(names):
    from stockagent.data_sync import working_set_policy
    prefix = 'stockagent-working-set-reader-'
    candidates = [name for name in names if isinstance(name,str) and name.startswith(prefix)]
    if not candidates:
        return {}
    try:
        registered = working_set_policy.enrollments()
    except (ValueError, OSError):
        return {}
    labels = {}
    for name in candidates:
        dataset = name[len(prefix):]
        if dataset in registered and dataset.startswith('offline-workset-futures-'):
            labels[name] = '期貨研究按需讀取 · ' + dataset.removeprefix('offline-workset-futures-')
        elif dataset in registered and dataset == 'offline-workset-strategy-research':
            labels[name] = '策略研究按需讀取'
    return labels

TIMER_OVERRIDES = {f'stockagent-tw-signal-phase-observer@{phase}': f'stockagent-tw-signal-phase-{phase}'
                   for phase in ('close', 'futures_preopen', 'opening', 'preopen')}
STATES = frozenset({'ready', 'running', 'waiting', 'blocked', 'failed', 'unknown'})
REASONS = {
    'unit_unobserved': '無法讀取 systemd 服務狀態',
    'service_failed': '服務最近一次執行失敗',
    'remote_post_delivery_failed': '期貨交付主程序已退出，後續回傳程序失敗，等原排程重試',
    'liquidation_sources_unavailable': '金融消費評議資料連線逾時，司法院來源拒絕目前憑證',
    'judicial_credentials_rejected': '金融消費評議已核對，司法院增量與歷史資料仍需有效憑證',
    'reader_E_guest_capacity': '上次按需還原時，E 資料卷扣除預留及在途寫入後空間不足',
    'reader_E_backing_capacity': '上次按需還原時，Windows E 實體碟扣除預留及在途寫入後空間不足',
    'owner_inactive': '常駐服務目前未運行',
    'owner_starting': '原服務正在啟動並驗收',
    'handoff_lock_busy': '交接暫等原執行者釋出鎖，依原排程重試',
    'timer_inactive': '自動排程目前未運行',
    'timer_not_enabled': '自動排程尚未設定開機啟動',
    'timer_elapsed': '排程已啟用，但沒有下一次觸發',
    'scheduled': '原排程已啟用',
    'owner_running': '原服務正常運行',
    'mount_identity': 'C／E／D 掛載身分無法核對',
    'provider_workspace': '已驗證下載器使用登錄的 E 槽工作路徑',
    'provider_workspace_unavailable': '下載器的 E 槽工作路徑或交接收據無法核對',
    'headroom_unknown': '等待 E 檔案系統與 Windows E 的新容量樣本',
    'headroom_leases_unknown': '等待 E 槽寫入預約清冊，暫無法估計可用週轉額度',
    'headroom_leased': '等待在途寫入結束並釋出預約空間',
    'headroom_shortfall': 'E 可用容量低於原遷移目標',
    'headroom_ready': 'E 可用容量達到原遷移目標',
    'headroom_next_batch': 'E 已達保留線，等待下一批暫存所需的空間',
    'headroom_migration_turnover': 'E 遷移暫存仍可用週轉額度，日常寫入等保留空間補回',
    'cold_headroom_unknown': '等待 Windows D 的新容量樣本',
    'cold_headroom_shortfall': 'D 可用空間低於冷庫寫入保留線',
    'cold_headroom_wait_owner': 'D 槽回收已排程，正在等目前的持鎖工作交接',
    'cold_headroom_next_batch': 'D 已達保留線，等待下一批提交所需的可寫空間',
    'cold_headroom_turnover': 'D 正在補永久封存的空間，暫時壓縮仍有週轉額度',
    'cold_headroom_ready': 'D 槽可用容量已達目前核對的門檻',
    'catalog_pending': '仍有來源基準等待提交',
    'catalog_ready': '清冊中的來源基準均有提交證據',
    'rollout_pending': '既有 worker 等待安全交接點',
    'rollout_failed': '新版 worker 或讀取器驗收失敗',
    'rollout_ready': 'worker 與讀取器的版本驗收相符',
    'finmind_pending': '等待 FinMind 提交 D 並驗證 E 讀取交接',
    'finmind_active': 'FinMind 正在進行讀取交接或 C 副本回收',
    'finmind_ready': 'FinMind 讀取交接與 C 副本回收已驗收',
    'finmind_blocked': 'FinMind 讀取或回收目前有阻礙',
    'lane_pending': '依原收據逐批接續，等候剩餘項目完成',
    'lane_ready': '原工作收據證明本階段已驗收',
    'daily_mode_pending': '等所有遷移條件完成後自動切換為日更',
    'daily_mode_ready': '已依原驗收收據切換為日更模式',
    'evidence_unavailable': '目前尚無可核對的收據',
    'source_events_pending': '來源事件索引正在重新驗收或等待穩定讀取',
    'source_events_invalid': '來源事件索引的事件世代已失效',
    'source_events_ready': '來源事件索引接受了現行來源世代',
    'remote_unavailable': '遠端主機暫時無法連線，成果回傳等原排程重試',
    'upstream_paused': '已依原維運安排暫停的離機備份',
}
CHECKS = {
    'mounts': ('C／E／D 掛載身分', None),
    'provider-finlab': ('FinLab 增量工作路徑', 'stockagent-finlab-local-refresh'),
    'provider-finmind': ('FinMind 增量工作路徑', 'stockagent-finmind-quota-snapshot'),
    'provider-tej': ('TEJ 增量工作路徑', 'stockagent-tej-api-trial'),
    'E-headroom': ('E 槽容量目標', 'stockagent-packed-object-placement'),
    'D-headroom': ('D 槽冷庫寫入容量', 'stockagent-cold-tiers'),
    'catalog': ('冷庫來源基準', 'stockagent-storage-lifecycle'),
    'worker': ('儲存 worker 安全交接', 'stockagent-transport-relocation'),
    'finmind-reader': ('FinMind 讀取交接與 C 回收', 'stockagent-storage-lifecycle'),
    'source-events': ('來源事件索引', 'stockagent-monitor-source-events'),
    'D_residency': ('從 E 暫存回存 D 冷庫', 'stockagent-packed-object-placement'),
    'repacking': ('舊格式依資料集重封裝', 'stockagent-source-local-repack'),
    'old_generations': ('舊世代引用檢核與回收', 'stockagent-source-local-retirement'),
    'C_retirement': ('C 歷史副本讀取交接與回收', 'stockagent-wsl-retirement-queue'),
    'daily_baseline': ('日更增量基準', 'stockagent-source-local-retirement'),
    'daily_mode': ('原遷移排程切換到日更', 'stockagent-source-local-retirement'),
}


def _receipt_time(value):
    try:
        parsed = datetime.fromisoformat(value)
        return parsed.timestamp() if parsed.tzinfo is not None else None
    except (TypeError, ValueError, OverflowError):
        return None


def _available(capacities, name, now):
    sample = capacities.get(name) or {}
    if not isinstance(sample, dict):
        return None
    measured = _receipt_time(sample.get('observed_at_utc'))
    available = sample.get('available_bytes')
    if (sample.get('state') == 'measured' and measured is not None and -5 <= now-measured <= MAX_SAMPLE_AGE
            and type(available) is int and available >= 0):
        return available
    return None


def _workspace_headroom(capacities, now, minimum, batch_target, migration_floor=None, reserved=0):
    guest, backing = (_available(capacities, name, now) for name in ('penguin-workspace', 'penguin-e'))
    available = min(guest, backing) if None not in (guest, backing) else None
    if available is None or minimum is None:
        state = ('unknown', 'headroom_unknown')
    elif type(reserved) is not int or reserved < 0:
        state = ('unknown', 'headroom_leases_unknown')
    elif available < minimum:
        state = (('waiting', 'headroom_migration_turnover')
                 if type(migration_floor) is int and 0 < migration_floor <= available - reserved
                 else ('waiting', 'headroom_leased') if type(migration_floor) is int and 0 < migration_floor <= available
                 else ('blocked', 'headroom_shortfall'))
    elif available - reserved < minimum:
        state = ('waiting', 'headroom_leased')
    elif batch_target is not None and available - reserved < batch_target:
        state = ('waiting', 'headroom_next_batch')
    else:
        state = ('ready', 'headroom_ready')
    return state, available


def _funded_pack(available, migration_floor, reserved, d_capacity, now):
    """One proposed historical wave. Never credit future deletions or codec scratch."""
    from stockagent.data_sync.archive_schedule import return_capacity_turn
    from stockagent.data_sync.dataset_migration import source_pack_runway

    d_free, d_floor = d_capacity.get('D_available_bytes'), d_capacity.get('D_target_bytes')
    if (not all(type(n) is int and 0 <= n < 2**63
                for n in (available, migration_floor, reserved, d_free, d_floor))
            or not migration_floor or not d_floor):
        return None
    _, returning = return_capacity_turn(now, path=D_CAPACITY_RECEIPT)
    return source_pack_runway(e_free=available, e_floor=migration_floor, reserved=reserved,
                              d_writable=max(0, d_free - d_floor - returning))['funded_pack_bytes']


def _cold_write_status(capacities, now):
    from stockagent.data_sync.packed_archive_headroom import D_RESERVE_BYTES

    available = _available(capacities, 'penguin-d', now)
    receipt = bounded_receipt(D_CAPACITY_RECEIPT, (
        'contract', 'observed_at_epoch', 'state', 'blocker', 'source_objects_deleted',
        'D_migration_target_bytes', 'D_source_target_bytes', 'prepared_required_free_bytes',
        'D_codec_work_floor_bytes', 'D_codec_max_object_bytes', 'prepared_funding_eta_epoch', 'D_source_eta_epoch',
    ), now=now).get('values', {})
    clock = receipt.get('observed_at_epoch')
    floor = D_RESERVE_BYTES
    target, blocker = floor, None
    scratch_floor = scratch_max = funding_eta = None
    if (receipt.get('contract') == 'stockagent.archive_return_capacity_recovery.v1'
            and type(clock) in (int, float) and -5 <= now-clock <= MAX_SAMPLE_AGE
            and type(receipt.get('source_objects_deleted')) is int and receipt['source_objects_deleted'] == 0):
        for key in ('D_migration_target_bytes', 'D_source_target_bytes', 'prepared_required_free_bytes'):
            requested = receipt.get(key)
            if type(requested) is int and floor <= requested < 2**63:
                target = max(target, requested)
        reason = receipt.get('blocker')
        native_floor, native_max = receipt.get('D_codec_work_floor_bytes'), receipt.get('D_codec_max_object_bytes')
        if (available is not None and type(native_floor) is int and 0 < native_floor <= floor
                and type(native_max) is int and 0 <= native_max <= floor):
            scratch_floor = native_floor
            scratch_max = min(native_max, max(0, available-native_floor)//2)
        if receipt.get('state') == 'waiting_owner' and isinstance(reason, str) and reason in D_OWNER_LABELS:
            blocker = reason
        for key, eta_key in (('prepared_required_free_bytes', 'prepared_funding_eta_epoch'),
                             ('D_source_target_bytes', 'D_source_eta_epoch')):
            estimate = receipt.get(eta_key)
            if (available is not None and available < target == receipt.get(key)
                    and type(estimate) in (int,float) and now < estimate <= now+20*366*86400):
                funding_eta = int(estimate)
    if available is None:
        status = ('unknown', 'cold_headroom_unknown')
    elif available < floor and scratch_max:
        status = ('waiting', 'cold_headroom_turnover')
    elif available < floor:
        status = ('blocked', 'cold_headroom_shortfall')
    elif blocker:
        status = ('waiting', 'cold_headroom_wait_owner')
    elif available < target:
        status = ('waiting', 'cold_headroom_next_batch')
    else:
        status = ('ready', 'cold_headroom_ready')
    benchmark = bounded_receipt(D_CAPACITY_RECEIPT.with_name('benchmark-report-capacity.json'), (
        'contract', 'observed_at_epoch', 'benchmark_reports_verified', 'benchmark_reclaimed_D_allocated_bytes'
    ), now=now).get('values', {})
    saved = benchmark.get('benchmark_reclaimed_D_allocated_bytes')
    if (benchmark.get('contract') != 'stockagent.closed_d_measurement_duplicates.v1.transparent_encoding.v1'
            or type(benchmark.get('benchmark_reports_verified')) is not int or benchmark['benchmark_reports_verified'] < 1
            or type(saved) is not int or not 0 <= saved < 2**63
            or type(benchmark.get('observed_at_epoch')) not in (int, float) or not 0 < benchmark['observed_at_epoch'] <= now+5):
        saved = None
    return status, {'D_available_bytes': available, 'D_target_bytes': floor,
                    'D_benchmark_reclaimed_bytes': saved,
                    'D_next_batch_funding_epoch': funding_eta,
                    'D_codec_work_floor_bytes':scratch_floor, 'D_codec_max_object_bytes':scratch_max,
                    'D_next_batch_target_bytes': target if target > floor else None, 'D_capacity_owner': blocker}


def project_capacity(health, capacities, *, now=None):
    """Refresh just capacity checks from the current minute's guarded volume samples."""
    if (not isinstance(health, dict) or health.get('contract') != CONTRACT
            or not isinstance(health.get('checks'), list)):
        return health
    now = time.time() if now is None else now
    minimum, target = health.get('E_target_bytes'), health.get('E_next_batch_target_bytes')
    reserved = health.get('E_reserved_growth_bytes', 0)
    e_status, e_available = _workspace_headroom(capacities, now,
        minimum if type(minimum) is int else None, target if type(target) is int else None,
        health.get('E_migration_floor_bytes'), reserved)
    d_status, d_capacity = _cold_write_status(capacities, now)
    status_by_volume = {'E-headroom': e_status, 'D-headroom': d_status}
    checks = []
    for row in health['checks']:
        if isinstance(row, dict) and (status := status_by_volume.get(row.get('id'))) is not None:
            row = {**row, 'state': status[0], 'reason': status[1]}
        checks.append(row)
    return {**health, 'checks': checks, 'E_available_bytes': e_available, **d_capacity,
            'funded_pack_bytes': _funded_pack(e_available, health.get('E_migration_floor_bytes'),
                                              health.get('E_reserved_growth_bytes'), d_capacity, now)}


def _last_workspace_recovery(now):
    from stockagent.data_sync.working_set_policy import CONTRACT as WORKING_SET

    last = None
    for name, kind in (('archived-interrupted-sdk-index', 'interrupted_index_archive'),
                       ('idle-research-restores', 'idle_research_retirement')):
        value = bounded_receipt(PRESSURE_STATE/(name+'.json'), ('contract', 'last_recovery'), now=now).get('values', {})
        event = value.get('last_recovery')
        if value.get('contract') != WORKING_SET+'.'+kind or not isinstance(event, dict):
            continue
        stamp, count = event.get('observed_at_epoch'), event.get('released_allocation_bytes')
        if (event.get('state') == 'retired' and type(stamp) in (int, float) and 0 < stamp <= now+5
                and type(count) is int and count > 0 and (last is None or stamp > last[0])):
            last = (stamp, count, kind)
    if last is None:
        return {}
    stamp, count, kind = last
    return {'E_last_reclaimed_at_utc': datetime.fromtimestamp(stamp, timezone.utc).isoformat(),
            'E_last_reclaimed_bytes': count, 'E_last_reclaimed_kind': kind}


def _unit_check(name, observation, *, remote_wait, backup_paused):
    unit, timer = observation.get('service', {}), observation.get('timer', {})
    if unit.get('LoadState') != 'loaded':
        return 'unknown', 'unit_unobserved'
    if name == 'stockagent-lifecycle-control-backup' and backup_paused and timer.get('ActiveState') != 'active':
        return 'waiting', 'upstream_paused'
    if name in DAEMONS:
        if unit.get('ActiveState') in {'activating', 'reloading'}:
            return 'waiting', 'owner_starting'
        if unit.get('ActiveState') == 'failed':
            if name == 'stockagent-minute-source-handoff-boot' and unit.get('ExecMainStatus') == '75':
                return 'waiting', 'handoff_lock_busy'
            return 'failed', 'service_failed'
        return ('ready', 'owner_running') if unit.get('ActiveState') == 'active' else ('failed', 'owner_inactive')
    if name in TIMERS:
        if observation.get('scheduler_active') is not True:
            return 'failed', 'timer_inactive'
        if observation.get('scheduler_enabled') is not True:
            return 'blocked', 'timer_not_enabled'
        if timer.get('SubState') == 'elapsed' and all(timer.get(key) in (None, '', '0', 'n/a', 'infinity')
                for key in ('NextElapseUSecRealtime', 'NextElapseUSecMonotonic')):
            return 'failed', 'timer_elapsed'
    if unit.get('ActiveState') == 'failed':
        if name == 'stockagent-remote-cold-artifact-ingress' and remote_wait:
            return 'waiting', 'remote_unavailable'
        if (name == 'stockagent-futures-session-opportunity-delivery'
                and unit.get('ExecMainStatus') == '0' and unit.get('Result') == 'exit-code'):
            return 'failed', 'remote_post_delivery_failed'
        return 'failed', 'service_failed'
    running = unit.get('ActiveState') == 'activating' or unit.get('SubState') == 'running'
    return ('running', 'owner_running') if running else ('ready', 'scheduled')


def _service_exit_epoch(unit):
    parts = (unit.get('ExecMainExitTimestamp') or '').split()
    if len(parts) == 4 and parts[3] in {'CST','UTC'}:
        try:
            zone = ZoneInfo('Asia/Taipei') if parts[3]=='CST' else timezone.utc
            return datetime.fromisoformat(' '.join(parts[1:3])).replace(tzinfo=zone).timestamp()
        except ValueError:
            return None
    return None


def _liquidation_failure_reason(repo, unit, now):
    exited = _service_exit_epoch(unit)
    if exited is None or unit.get('ExecMainStatus') not in ('0', '1'):
        return None
    report = bounded_receipt(repo/'artifacts/data_quality/tw_liquidation_index/status.json',
                             ('foi','judicial_delta','judicial_archives'), now=now)
    age = report.get('receipt_age_seconds')
    value = report.get('values', {})
    if not (report.get('read_state') == 'read' and type(age) in (int,float) and abs(now-age-exited)<=5
            and isinstance(value.get('foi'), dict) and all(isinstance(value.get(key),dict)
                and value[key].get('status')=='credentials_rejected' for key in ('judicial_delta','judicial_archives'))):
        return None
    if (unit.get('ExecMainStatus') == '1' and value['foi'].get('status')=='error'
            and value['foi'].get('reason')=='ConnectTimeout'):
        return 'liquidation_sources_unavailable'
    if (unit.get('ExecMainStatus') == '0' and unit.get('Result') == 'success'
            and unit.get('ActiveState') == 'inactive' and value['foi'].get('status')=='checked'):
        return 'judicial_credentials_rejected'
    return None


def _reader_capacity_reason(name, unit, now):
    from stockagent.data_sync.archived_working_sets import _state_root
    from stockagent.data_sync.desync_snapshots import SnapshotError
    dataset = name.removeprefix('stockagent-working-set-reader-')
    exited = _service_exit_epoch(unit)
    if unit.get('ExecMainStatus') != '75' or exited is None:
        return None
    try:
        record = bounded_receipt(_state_root(dataset)/'last-reader-capacity-wait.json',
            ('contract','dataset','state','reader_ready','observed_at_epoch','reason'), now=now).get('values', {})
    except (OSError, ValueError, KeyError, TypeError, SnapshotError):
        return None
    stamp = record.get('observed_at_epoch')
    if (record.get('contract') == 'stockagent.working_reader_capacity_wait.v1' and record.get('dataset') == dataset
            and record.get('state') == 'waiting_capacity' and record.get('reader_ready') is False
            and type(stamp) in (int,float) and abs(stamp-exited) <= 5):
        return {'filesystem_headroom_exhausted':'reader_E_guest_capacity',
                'source_workspace_backing_headroom_exhausted':'reader_E_backing_capacity'}.get(record.get('reason'))
    return None


def next_service_check(observation, now):
    if observation.get('scheduler_active') is not True:
        return None
    epoch = observation.get('next_timer_epoch')
    if type(epoch) in (int, float) and now < epoch < 2**53 / 1_000_000:
        return datetime.fromtimestamp(epoch, timezone.utc).isoformat()
    parts = (observation.get('timer', {}).get('NextElapseUSecRealtime') or '').split()
    if len(parts) < 3:
        return None
    try:
        next_at = datetime.fromisoformat(f'{parts[1]}T{parts[2]}').replace(tzinfo=ZoneInfo('Asia/Taipei'))
    except ValueError:
        return None
    if next_at.timestamp() > now:
        return next_at.astimezone(timezone.utc).isoformat()
    return None


def collect(repo, rows, capacities, *, now=None, window_policy=None, units=None):
    """Use the original minute observations and batched systemd readback."""
    from stockagent.data_sync import provider_workspace, workspace_volume
    from stockagent.data_sync.cold_primary import _check_d_primary_mount
    from stockagent.data_sync.desync_snapshots import SnapshotError

    failed_count = None
    observed_failures = set()
    if units is None:
        try:
            failed = failed_local_owners()
            failed_count = len(failed)
            observed_failures = {name.removesuffix('.service') for name in failed}
            optional = _on_demand_failure_labels(u.removesuffix('.service') for u in failed)
        except (OSError, ValueError, subprocess.SubprocessError):
            optional = {}
    else:
        optional = _on_demand_failure_labels(units)
    names = sorted(DAEMONS | TIMERS | OBSERVED | ADDITIONAL_FAILURES.keys() | optional.keys())
    if units is None:
        units = systemd_observations({name: name for name in names}, timer_overrides=TIMER_OVERRIDES,
                                     include_next=True)
    kinds = {name: next((row for row in rows if row.get('kind') == name and expected(row)), {}) for name, expected in (
        ('remote_return', lambda row: row.get('reason') == 'remote_return_connection_failed'),
        ('migration', lambda row: row.get('phase') == 'catalog_history_coverage'),
        ('workspace_worker_handoff', lambda row: True),
        ('finmind_history_handoff', lambda row: True),
    )}
    remote_wait = bool(kinds['remote_return'])
    base = migration.VERSION_STATE.parent
    unit_clock = time.time() if now is None else now
    source = bounded_receipt(base/'source-replication-status.json', ('state', 'observed_at_utc'), now=unit_clock)
    paused = source_replication_pause_confirmed(base, source.get('values', {}), now=unit_clock)
    services = []
    for name in names:
        observation = units.get(name, {})
        if name in observed_failures and not observation.get('service',{}).get('ActiveState'):
            # A slow systemctl show can time out after list-units already
            # confirmed this registered failure. Keep that fact, without
            # inventing an exit code, timer deadline or missing service.
            services.append({'id':name,'state':'failed','reason':'service_failed'})
            continue
        unit = observation.get('service', {})
        liquidation = (_liquidation_failure_reason(repo, unit, unit_clock)
                       if name == 'stockagent-tw-liquidation-index' else None)
        if liquidation == 'judicial_credentials_rejected':
            # The daily worker can exit successfully with partial coverage.
            # Keep this dependency visible independently of systemd failures.
            state, reason = 'blocked', liquidation
        elif (name in ADDITIONAL_FAILURES or name in optional) and unit.get('ActiveState') != 'failed':
            continue
        else:
            state, reason = _unit_check(name, observation, remote_wait=remote_wait, backup_paused=paused)
        if state == 'failed' and name.startswith('stockagent-working-set-reader-'):
            reason = _reader_capacity_reason(name, observation.get('service', {}), unit_clock) or reason
        elif state == 'failed' and liquidation:
            reason = liquidation
        service = {'id': name, 'state': state, 'reason': reason}
        if state in {'failed', 'blocked', 'waiting'} and (next_at := next_service_check(observation, unit_clock)):
            service['next_check_at_utc'] = next_at
        services.append(service)

    checks = {}
    workspace_minimum = None
    try:
        config = workspace_volume.configuration()
        workspace = workspace_volume.check(c=config)
        if Path(workspace['mount_point']).stat().st_dev == repo.stat().st_dev:
            raise SnapshotError('source and work volume use the same device')
        _check_d_primary_mount(Path(config['cold_root']))
        checks['mounts'] = ('ready', 'owner_running')
        workspace_minimum = workspace_volume.catalog_write_reserve(config)
    except (OSError, ValueError, KeyError, SnapshotError):
        checks['mounts'] = ('failed', 'mount_identity')
    if repo == provider_workspace.ROOT:
        try:
            placements = provider_workspace.load()['providers']
        except (OSError, ValueError, KeyError, TypeError, SnapshotError):
            placements = {}
        for name in provider_workspace.PROVIDERS:
            try:
                if provider_workspace.MIGRATION_FENCE.exists():
                    raise SnapshotError('provider placement is changing')
                provider_workspace.check_entry(name, placements[name])
                checks['provider-'+name] = ('ready', 'provider_workspace')
            except (OSError, ValueError, KeyError, TypeError, SnapshotError):
                checks['provider-'+name] = ('blocked', 'provider_workspace_unavailable')
    now = time.time() if now is None else now
    batch_target = migration_floor = None
    reserved = 0
    if workspace_minimum is not None and config.get('mount_point') == '/srv/stockagent-workspace':
        try:
            reserved = workspace_volume.observed_reserved_growth(config)
        except (OSError, ValueError, KeyError, SnapshotError):
            reserved = None
    if workspace_minimum is not None and (window_policy or {}).get('mode') == 'continuous':
        scratch = workspace_volume.scratch_write_reserve(config, migration=True)
        if scratch < workspace_minimum:
            migration_floor = scratch
        required = workspace_volume.catalog_reclaim_target(workspace_minimum)
        if required > workspace_minimum:
            batch_target = required
    checks['E-headroom'], available = _workspace_headroom(capacities, now, workspace_minimum, batch_target,
                                                         migration_floor, reserved)
    checks['D-headroom'], d_capacity = _cold_write_status(capacities, now)

    catalog = kinds.get('migration', {})
    if catalog.get('state') == 'completed' and catalog.get('complete_evidence') is True:
        checks['catalog'] = ('ready', 'catalog_ready')
    elif catalog.get('total_items'):
        checks['catalog'] = ('waiting', 'catalog_pending')
    handoff = kinds.get('workspace_worker_handoff', {})
    if handoff.get('state') in {'blocked', 'failed'}:
        checks['worker'] = ('failed', 'rollout_failed')
    elif handoff.get('state') == 'completed' and handoff.get('complete_evidence') is True:
        checks['worker'] = ('ready', 'rollout_ready')
    elif handoff.get('state') == 'waiting':
        checks['worker'] = ('waiting', 'rollout_pending')
    reader = kinds.get('finmind_history_handoff', {})
    if reader.get('state') in {'blocked', 'failed'}:
        checks['finmind-reader'] = ('blocked', 'finmind_blocked')
    elif reader.get('state') == 'completed' and reader.get('complete_evidence') is True:
        checks['finmind-reader'] = ('ready', 'finmind_ready')
    elif reader.get('state') == 'running':
        checks['finmind-reader'] = ('running', 'finmind_active')
    elif reader.get('state') == 'waiting':
        checks['finmind-reader'] = ('waiting', 'finmind_pending')
    observer = source_observer_checkpoint(repo)
    checks['source-events'] = {
        'valid': ('ready', 'source_events_ready'),
        'pending': ('waiting', 'source_events_pending'),
        'invalid': ('failed', 'source_events_invalid'),
    }.get(observer, ('unknown', 'evidence_unavailable'))
    policy = window_policy or {}
    mode = policy.get('mode')
    pending = policy.get('pending') or {}
    for name in migration.LANES[1:]:
        count = pending.get(name)
        if type(count) is int and count >= 0:
            checks[name] = ('waiting', 'lane_pending') if count else ('ready', 'lane_ready')
    if mode == 'incremental_only':
        checks['daily_mode'] = ('ready', 'daily_mode_ready')
    elif mode == 'continuous':
        checks['daily_mode'] = ('waiting', 'daily_mode_pending')
    signals = []
    for name in CHECKS:
        state, reason = checks.get(name, ('unknown', 'evidence_unavailable'))
        signals.append({'id': name, 'state': state, 'reason': reason, 'remaining': pending.get(name)})
    return {
        'contract': CONTRACT, 'observed_at_utc': datetime.fromtimestamp(now, timezone.utc).isoformat(),
        'services': services, 'checks': signals, 'catalog_completed': catalog.get('completed_items'),
        'catalog_total': catalog.get('total_items'),
        'E_target_bytes': workspace_minimum, 'E_available_bytes': available,
        'E_next_batch_target_bytes': batch_target, 'E_migration_floor_bytes': migration_floor,
        'E_reserved_growth_bytes': reserved,
        'funded_pack_bytes': _funded_pack(available, migration_floor, reserved, d_capacity, now),
        **d_capacity, **_last_workspace_recovery(now),
        **({'host_failed_service_count':failed_count} if failed_count is not None else {}),
    }


def public_status(value, *, now=None):
    now = time.time() if now is None else now
    if not isinstance(value, dict) or value.get('contract') != CONTRACT:
        return None
    stamp = _receipt_time(value.get('observed_at_utc'))
    if stamp is None or not -5 <= now-stamp <= MAX_SAMPLE_AGE:
        return {'contract': CONTRACT, 'state': 'unknown', 'reason': REASONS['evidence_unavailable'],
                'observed_at_utc': datetime.fromtimestamp(stamp, timezone.utc).isoformat() if stamp else None}

    raw_services = value.get('services')
    optional = dict(ADDITIONAL_FAILURES)
    if isinstance(raw_services, list):
        optional.update(_on_demand_failure_labels(row.get('id') for row in raw_services[:256] if isinstance(row, dict)))

    def rows(key, allowed):
        values = value.get(key)
        result = {}
        if isinstance(values, list):
            for row in values[:256]:
                if not isinstance(row, dict):
                    continue
                name, state, reason = (row.get(k) for k in ('id', 'state', 'reason'))
                if all(isinstance(v, str) for v in (name, state, reason)) and name in allowed and state in STATES and reason in REASONS:
                    if (key == 'services' and name in optional and state != 'failed'
                            and (name, state, reason) != ('stockagent-tw-liquidation-index', 'blocked',
                                                         'judicial_credentials_rejected')):
                        continue
                    result[name] = {'id': name, 'state': state, 'reason': REASONS[reason]}
                    remaining = row.get('remaining')
                    if type(remaining) is int and remaining >= 0:
                        result[name]['remaining'] = remaining
                    next_at = _receipt_time(row.get('next_check_at_utc'))
                    if key == 'services' and next_at is not None and 0 < next_at-now <= 366*86400:
                        result[name]['next_check_at_utc'] = datetime.fromtimestamp(next_at, timezone.utc).isoformat()
        return list(result.values())

    checks = rows('checks', CHECKS)
    for row in checks:
        row['label'], row['owner'] = CHECKS[row['id']]
    required = DAEMONS | TIMERS | OBSERVED
    services = rows('services', required | optional.keys())
    for row in services:
        if row['id'] in optional:
            row['label'] = optional[row['id']]
    count = len(checks) + sum(row['id'] in required for row in services)
    issues = sum(row['state'] in {'failed', 'blocked', 'unknown'} for row in checks + services)
    waiting = sum(row['state'] in {'waiting', 'running'} for row in checks + services)
    pending = any(row['state'] != 'ready' for row in checks) or any(
        row['id'] in DAEMONS and row['state'] != 'ready' for row in services)
    if issues or count != len(CHECKS) + len(required):
        outcome = 'blocked'
    else:
        outcome = 'waiting' if pending else 'ready'
    result = {
        'contract': CONTRACT, 'observed_at_utc': value['observed_at_utc'], 'state': outcome,
        'checks': checks, 'services': services, 'issues': issues, 'waiting': waiting,
        **{key: value.get(key) for key in ('catalog_completed', 'catalog_total', 'host_failed_service_count',
                                         'E_target_bytes', 'E_available_bytes', 'E_next_batch_target_bytes', 'E_migration_floor_bytes',
                                         'E_reserved_growth_bytes', 'funded_pack_bytes',
                                         'D_target_bytes', 'D_available_bytes', 'D_next_batch_target_bytes',
                                         'D_codec_work_floor_bytes', 'D_codec_max_object_bytes', 'D_benchmark_reclaimed_bytes',
                                         'D_next_batch_funding_epoch',
                                         'E_last_reclaimed_bytes')
           if type(value.get(key)) is int and value[key] >= 0},
    }
    owner = value.get('D_capacity_owner')
    if isinstance(owner, str) and owner in D_OWNER_LABELS:
        result['D_capacity_owner'] = D_OWNER_LABELS[owner]
    kind, reclaimed_at = value.get('E_last_reclaimed_kind'), value.get('E_last_reclaimed_at_utc')
    reclaimed_stamp = _receipt_time(reclaimed_at)
    if (kind in ('interrupted_index_archive', 'idle_research_retirement') and reclaimed_stamp is not None
            and 0 < reclaimed_stamp <= now+5 and result.get('E_last_reclaimed_bytes', 0) > 0):
        result.update(E_last_reclaimed_at_utc=reclaimed_at, E_last_reclaimed_kind=kind)
    else:
        result.pop('E_last_reclaimed_bytes', None)
    return result
