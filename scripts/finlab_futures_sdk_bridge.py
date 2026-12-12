"""Private stdin-only adapter used by the existing FinLab minute owner."""
from __future__ import annotations

from contextlib import redirect_stderr, redirect_stdout
from datetime import UTC, date, datetime
import importlib.metadata
import io
import json
from pathlib import Path
import sys


def main() -> int:
    # SDK output and provider exception text can contain private details; only
    # a sanitized status reaches the parent. Never persist the supplied session.
    captured = io.StringIO()
    with redirect_stdout(captured), redirect_stderr(captured):
        request = json.load(sys.stdin)
        from scripts.download_finlab_intraday import (FuturesWorkspaceUnavailableBeforeSource,
                                                      fetch_futures_range, initialize_intraday_worker)
        root, key = Path(request['root']), request['key']
        version = importlib.metadata.version('finlab')
        workspace = request.get('futures_workspace', False)
        if (version != '2.2.18' or not key.startswith('tw_futures_minute:')
                or type(workspace) is not bool
                or ('days' in request and ('day' in request or not workspace))):
            return 2
        initialize_intraday_worker(request['session'], keepalive=False)
        # The owner persists validated immutable day partitions. Use memory
        # for the SDK's request cache instead of another source copy on disk.
        from finlab import data
        data.set_storage(data.CacheStorage())
        if 'days' in request:
            try:
                days = [date.fromisoformat(value) for value in request['days']]
                result = {'sdk_version': version, 'outcomes': fetch_futures_range(root, key, days)}
            except FuturesWorkspaceUnavailableBeforeSource:
                result = {'sdk_version': version, 'failure': 'workspace_unavailable_before_source'}
            except Exception:
                # The caller rechecks durable native day receipts before it
                # classifies unresolved parts of an interrupted window.
                result = {'sdk_version': version, 'failure': 'source_outcome_unknown'}
        else:
            result = _single(root, key, date.fromisoformat(request['day']), version, workspace)
    print(json.dumps(result, ensure_ascii=False))
    return 0


def _single(root: Path, key: str, day: date, version: str, workspace: bool) -> dict:
    from downloader.artifact_io import atomic_write_json
    from scripts.download_finlab_intraday import (FuturesWorkspacePersistenceUnknown,
        FuturesWorkspaceUnavailableBeforeSource, _partition_paths, fetch_partition, record_failed_partition)

    try:
        receipt = fetch_partition(root, key, day, now=datetime.now(UTC), force_download=False,
                                  futures_workspace=workspace)
        return {'sdk_version': version, 'status': receipt['status']}
    except FuturesWorkspaceUnavailableBeforeSource:
        return {'sdk_version': version, 'failure': 'workspace_unavailable_before_source'}
    except FuturesWorkspacePersistenceUnknown:
        _, attempt = _partition_paths(root, key, day)
        atomic_write_json(attempt, {'dataset': key, 'trade_date': day.isoformat(),
            'status': 'source_outcome_unknown', 'attempted_at_utc': datetime.now(UTC).isoformat(),
            'exception_class': 'FuturesWorkspacePersistenceUnknown', 'message_retained': False})
        return {'sdk_version': version, 'failure': 'source_outcome_unknown'}
    except Exception as exc:
        return {'sdk_version': version, 'failure': record_failed_partition(root, key, day, exc)}


if __name__ == '__main__':
    raise SystemExit(main())
