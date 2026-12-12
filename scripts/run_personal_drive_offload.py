"""Resume the fixed, specifically authorized personal D-volume cohort."""

import os
from pathlib import Path
import sys

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from stockagent.data_sync.personal_drive_offload import run_owner
from stockagent.data_sync.packed_snapshots import PackedPublicationBusy


if __name__ == "__main__":
    os.umask(0o077)
    try:
        run_owner()
    except PackedPublicationBusy:
        pass
    except Exception as error:
        # Journald must never receive personal file names or OAuth parameters.
        print("Personal Drive worker deferred:", type(error).__name__, file=sys.stderr)
        raise SystemExit(1)
