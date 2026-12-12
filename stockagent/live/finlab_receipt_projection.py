"""One monitor publication shares source-qualified narrow FinLab receipts.

The existing bar source cache owns persistence and checksums. This object lives
only for that publication; every later reader rechecks the file's full identity.
Directory discovery remains fresh, including additions and removals.
"""
from stockagent.live.tick_inventory import _signature

FIELDS=frozenset({
    'dataset','status','rows','rows_with_values','non_null_values','parquet_path',
    'source_index_dtype','first_non_null_source_index','last_non_null_source_index',
    'event_time_column','first_event_at','last_event_at','fetched_at_utc',
    'source_check_mode','storage_layout','source_rows','field_columns',
})
PREFIX='finlab-receipt-v3:'


def project(value):
    return {key:value[key] for key in value if key in FIELDS}


class ReceiptProjection:
    def __init__(self):
        self.entries={};self.hits=0;self.misses=0

    def remember(self,path,cached):
        if (isinstance(cached,dict) and isinstance(cached.get('value'),dict)
                and isinstance(cached.get('signature'),list)
                and len(cached['signature'])==1 and cached['signature'][0][0]==str(path)):
            self.entries[str(path)]=(cached['signature'][0][1],dict(cached['value']))

    def read(self,path):
        entry=self.entries.get(str(path))
        try:same=entry is not None and entry[0] is not None and entry[0]==_signature(path)
        except OSError:same=False
        if not same:
            self.misses+=1;return None
        self.hits+=1
        return dict(entry[1])
