#!/usr/bin/env python3
"""Prepare one enrolled original-path E reader; never call a provider API."""
from pathlib import Path
import argparse
import json
import sys
import time

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from stockagent.data_sync.archived_working_sets import prepare_reader, _state_root, _regular_json
from stockagent.data_sync.completed_forward_capacity import CapacityDeferred
from stockagent.data_sync.desync_snapshots import atomic_write_json
from stockagent.data_sync.working_set_policy import enrollments


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('dataset', choices=tuple(enrollments()))
    parser.add_argument('--cache-compressed-images',action='store_true')
    parser.add_argument('--remaining-only',action='store_true')
    args = parser.parse_args(argv)
    if args.cache_compressed_images:
        from stockagent.data_sync import minute_cache_archive as images
        if args.dataset!=images.DATASET:parser.error('compressed cache is restricted to the enrolled minute dataset')
        state=_state_root(args.dataset)
        result=images.cache_images(_regular_json(state/'reader.json'),state,remaining_only=args.remaining_only)
    else:
        if args.remaining_only:parser.error('--remaining-only requires --cache-compressed-images')
        try:
            prepare_reader(args.dataset)
        except CapacityDeferred as error:
            fields = ('reason','available_bytes','required_bytes','minimum_free_bytes','requested_growth_bytes',
                      'reserved_and_requested_growth_bytes')
            refused = {'contract':'stockagent.working_reader_capacity_wait.v1', 'dataset':args.dataset,
                       'state':'waiting_capacity', 'observed_at_epoch':time.time(), 'reader_ready':False,
                       **{key:error.details[key] for key in fields if key in error.details}}
            free, floor, total = (refused.get(key) for key in
                                  ('available_bytes', 'minimum_free_bytes', 'reserved_and_requested_growth_bytes'))
            if all(type(value) is int and value >= 0 for value in (free, floor, total)):
                refused['shortfall_bytes'] = max(0, floor + total - free)
            state = _state_root(args.dataset)
            try:
                if state.is_dir() and state.resolve() == state:
                    atomic_write_json(state/'last-reader-capacity-wait.json', refused)
            except OSError as failure:
                refused['receipt_write_errno'] = failure.errno
            print(json.dumps(refused),flush=True)
            return 75
        result={'dataset':args.dataset,'state':'E_working_copy_ready','new_E_writes_accepted_by_D':False}
    print(json.dumps(result))
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
