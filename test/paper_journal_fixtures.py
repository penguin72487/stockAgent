"""Tiny journal sources shared without importing unrelated reader test APIs."""
from stockagent.live import paper_journal as journal


def seed(root, raw=b'{"session_date":"2026-10-06","quantity":1000}\n', name="signals.jsonl"):
    path = root / name
    path.write_bytes(raw)
    return path, journal.publish_snapshot(path, operation="seed")
