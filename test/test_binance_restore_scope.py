"""Transport integrity and the working reader's generation are separate checks."""

from hashlib import sha256
import json
import polars as pl
import pytest

from downloader import artifact_io
from downloader.download_binance_public_archive import _canonical_merge
from downloader.source_parquet_io import read_parquet
from stockagent.data import parquet_io
from stockagent.data.partitioned_parquet import ParquetSource
from stockagent.data.working_parquet import reference_path
from stockagent.data_sync import packed_metadata
from stockagent.data_sync import packed_publication_recovery as recovery
from stockagent.data_sync import packed_snapshots as packed
from stockagent.data_sync.binance_closed_month import compare_month
import test_binance_working_month as working_trial
import test_binance_closed_month as samples
import test_packed_publication_recovery as native

month, SCOPE, DAY = samples.month, samples.SCOPE, samples.DAY


def digest(data):
    return sha256(data).hexdigest()


def relative(symbol):
    return f"spot/{symbol}/{SCOPE['month']}.parquet"


def options(tmp_path, monkeypatch, schema, spill):
    monkeypatch.setattr(packed, "METADATA_MEMORY_ROWS", 1 if spill else 1024)
    monkeypatch.setattr(
        packed_metadata, "_metadata_scratch_location", lambda: (tmp_path, 0, False)
    )
    monkeypatch.setattr(packed, "_notify_packed_publication", lambda *a, **kw: None)
    opts = dict(node_id="owner", loose_file_threshold_bytes=2048, pack_buckets=2)
    if schema == 2:
        opts["file_chunk_bytes"] = 32768
    return opts


def publish_next(cold, source, old, opts, monkeypatch, commit):
    issued = []
    atomic = packed.atomic_write_json

    class Halt(Exception):
        pass

    def journal(path, obj, **kw):
        if path == old.head_path:
            token = recovery.Transition.prepare("operation", "attempt", old, obj)
            data = token.encode()
            issued.append((data, digest(data)))
            if not commit:
                raise Halt
        return atomic(path, obj, **kw)

    with monkeypatch.context() as patch:
        patch.setattr(packed, "atomic_write_json", journal)
        try:
            packed.publish_packed_snapshot(
                cold,
                "demo",
                source,
                **opts,
                expected_incremental_base=native.bind(old),
                merge_previous_missing_files=True,
                require_previous_files_present=True,
            )
        except Halt:
            assert not commit
        else:
            assert commit
    ((data, pin),) = issued
    return recovery.Transition.recover(
        data,
        expected_sha256=pin,
        operation="operation",
        attempt="attempt",
        base=native.bind(old),
        dataset="demo",
        node="owner",
    )


def build(
    tmp_path, monkeypatch, frame, *, fault="clean", schema=1, spill=False, commit=True
):
    opts = options(tmp_path, monkeypatch, schema, spill)
    source = tmp_path / "source"
    path = source / relative(SCOPE["symbol"])
    path.parent.mkdir(parents=True)
    cold = tmp_path / "cold"
    days = list(frame.iter_slices(DAY))
    legacy = pl.concat(days[:14] + days[15:]) if fault in {"late", "partial"} else frame
    artifact_io.atomic_write_parquet(path, legacy)
    original = path.read_bytes()
    old = packed.publish_packed_snapshot(cold, "demo", source, **opts)
    assert old.manifest["schema_version"] == schema
    other = samples.newer(days[5]).with_columns(taker_buy_base_volume=pl.lit(-0.0))
    update = [other]
    if fault == "late":
        update.append(days[14])
    expected = _canonical_merge(legacy, update)
    base = digest(original)
    if fault == "old_pointer":
        first = working_trial.send(path, [days[0]], base)
        old_ref = reference_path(path).read_bytes()
        base = first["source_sha256"]
    result = working_trial.send(path, update, base)
    assert original == path.read_bytes()
    ref = reference_path(path)
    right = ref.read_bytes()
    if fault == "no_reference":
        ref.rename(tmp_path / "withheld-reference")
    elif fault == "old_pointer":
        ref.write_bytes(old_ref)
    elif fault == "bad_count":
        wrong = json.loads(right)
        wrong["rows"] += DAY
        ref.write_text(json.dumps(wrong))
    event = publish_next(cold, source, old, opts, monkeypatch, commit)
    private = tmp_path / "restored"
    private.mkdir(mode=0o700)
    return dict(
        cold=cold,
        source=source,
        event=event,
        target=private,
        expected=expected,
        original=original,
        legacy=legacy,
        ref=right,
        working=result,
        scope=SCOPE,
        schema=schema,
        fault=fault,
        commit=commit,
        spill=spill,
    )


def read_both(path):
    a = read_parquet(path)
    b = pl.from_arrow(parquet_io.read_table(path))
    assert a.schema == b.schema and a.equals(b)
    assert (
        a["taker_buy_base_volume"].to_numpy().tobytes()
        == b["taker_buy_base_volume"].to_numpy().tobytes()
    )
    return a


@pytest.mark.parametrize(
    "fault", ["clean", "no_reference", "old_pointer", "bad_count", "partial", "late"]
)
def test_existing_boundaries(tmp_path, monkeypatch, month, fault):
    case = build(tmp_path, monkeypatch, month, fault=fault, schema=1, spill=False)
    root = case["target"]
    path = root / relative(SCOPE["symbol"])
    with native.guard(case["cold"]):
        proof = recovery.reconstruct_visible(case["cold"], case["event"], root)
        assert proof["state"] == "candidate_visible"
        assert native.image(root) == native.image(case["source"])
        assert path.read_bytes() == case["original"]
        a = read_both(path)
        with ParquetSource(path, verify_cache=False) as src:
            pin = src.byte_sha256
            assert src.rows == a.height
    expected = case["expected"]
    equal = a.equals(expected)
    same = pin == case["working"]["source_sha256"]
    if fault in ("no_reference", "old_pointer"):
        assert (
            a.equals(month) and not equal and not same and a.height == expected.height
        )
        with pytest.raises(ValueError, match="candle_bits"):
            compare_month(expected, a, **SCOPE)
    elif fault == "partial":
        assert a.height == 28 * DAY and equal and same
        with pytest.raises(ValueError, match="row_count"):
            compare_month(expected, a, **SCOPE)
    else:
        assert same and equal
        compare_month(expected, a, **SCOPE)
    ref = reference_path(path)
    bound = ref.is_file() and ref.read_bytes() == case["ref"]
    assert bound == (fault not in ("old_pointer", "no_reference", "bad_count"))
    print(
        "TRIAL",
        json.dumps(
            dict(
                fault=fault,
                restored=proof["files"],
                rows=a.height,
                reference_matches=bound,
                working_matches=same,
                ordered_match=equal,
                controls=proof["state"],
            ),
            sort_keys=True,
        ),
        flush=True,
    )
