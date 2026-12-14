from scripts.reclaim_wsl_backfill_memory import GIB, reclaim_budget_bytes


def test_windows_memory_uses_another_trusted_session_and_strict_numeric_reading(monkeypatch):
    from types import SimpleNamespace
    from scripts import reclaim_wsl_backfill_memory as memory

    calls = []
    def probe(argv, *, env, **kwargs):
        endpoint = env["WSL_INTEROP"]
        calls.append(endpoint)
        if endpoint == "stale":
            raise OSError("closed")
        return SimpleNamespace(returncode=0, stdout=b"12345\r\n")

    monkeypatch.setattr(memory, "_windows_interop_candidates", lambda: [("stale",), ("live",), ("other",)])
    monkeypatch.setattr(memory, "_shared_interop_admission", lambda _: None)
    monkeypatch.setattr(memory, "_powershell_path", lambda: "powershell")
    monkeypatch.setattr(memory, "_interop_signature", lambda endpoint: (endpoint,))
    monkeypatch.setattr(memory, "_probe", probe)
    assert memory._windows_free_bytes() == 12345
    assert calls == ["stale", "live"]
    calls.clear()
    monkeypatch.setattr(memory, "_shared_interop_admission", lambda _: (("live",), 0))
    assert memory._windows_free_bytes() == 12345
    assert calls == ["live"]
    monkeypatch.setattr(memory, "_interop_signature", lambda endpoint: None)
    assert memory._windows_free_bytes() is None
    monkeypatch.setattr(memory, "_interop_signature", lambda endpoint: (endpoint,))
    monkeypatch.setattr(memory, "_probe", lambda *a, **k: SimpleNamespace(returncode=0, stdout=b"error 500"))
    assert memory._windows_free_bytes() is None


def test_no_reclaim_when_windows_has_headroom():
    assert reclaim_budget_bytes(
        windows_free_bytes=36 * GIB,
        lazyfree_bytes=20 * GIB,
        min_free_bytes=32 * GIB,
        max_reclaim_bytes=4 * GIB,
        lazyfree_reserve_bytes=2 * GIB,
    ) == 0


def test_reclaim_is_bounded_by_lazyfree_and_chunk():
    common = dict(
        windows_free_bytes=12 * GIB,
        min_free_bytes=32 * GIB,
        max_reclaim_bytes=4 * GIB,
        lazyfree_reserve_bytes=2 * GIB,
    )
    assert reclaim_budget_bytes(lazyfree_bytes=5 * GIB, **common) == 3 * GIB
    assert reclaim_budget_bytes(lazyfree_bytes=20 * GIB, **common) == 4 * GIB
    assert reclaim_budget_bytes(lazyfree_bytes=1 * GIB, **common) == 0
