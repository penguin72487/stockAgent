"""Native publication paired with independent archive approvals, in private trees."""

from dataclasses import replace
from hashlib import sha256
import json

import polars as pl
import pytest

from downloader import artifact_io
from downloader.download_binance_public_archive import (
    _parse_kline_zip,
    _canonical_merge,
)
from stockagent.data.working_parquet import reference_path
from stockagent.data_sync import binance_update_journal as j
from stockagent.data_sync import binance_restored_months as reader
from stockagent.data_sync import binance_working_month as writer
from stockagent.data_sync import binance_month_history as history
import test_binance_source_days as source
import test_binance_restore_scope as f
import test_binance_restore_gate as oracle


def pin(data):
    return sha256(data).hexdigest()


def same():
    return None


class Provider:
    """Separate fixture owner. No read of the completed journal to set pins."""

    def __init__(self, tmp, *, symbol="BTCUSDT", share=True):
        self.root = tmp / "source"
        self.log = tmp / ("journal-" + symbol)
        self.root.mkdir(mode=0o700, exist_ok=True)
        self.log.mkdir(mode=0o700)
        self.scope = dict(source.SCOPE, symbol=symbol)
        self.path = self.root / f.relative(symbol)
        self.path.parent.mkdir(parents=True)
        self.ref = reference_path(self.path)
        self.zip = {}
        self.items = {}
        self.tables = {}
        self.legacy = None
        self.history = []
        self.initial = self.raw = self.base = self.head = None
        self.approved = []
        self.counts = []
        self.session(share=share)

    def session(self, share=True):
        self.recorder = j.Recorder(
            self.root,
            self.log,
            read_zip=self.zip.__getitem__,
            guard=same,
            previous=self.head,
            share=share,
        )

    def day(self, day, revision=0):
        if (day, revision) not in self.items:
            token, raw = source.make_day(day, revision, **self.scope)
            self.items[day, revision] = token
            self.zip[token.sha256] = raw
            self.tables[token] = _parse_kline_zip(raw, token.item)
        return self.items[day, revision]

    def batch(self, days):
        return [self.tables[d] for d in days]

    def previous(self, kind, days):
        data = self.batch(days)
        if kind == "flat":
            artifact_io.atomic_write_parquet(self.path, pl.concat(data))
            self.legacy = self.base = pin(self.path.read_bytes())
        elif kind == "working":
            result = f.working_trial.send(self.path, data, scope=self.scope)
            self.base = result["source_sha256"]
            self.initial = self.raw = self.ref.read_bytes()
        else:
            raise ValueError("kind")

    def request(self, days):
        attempt = "step." + str(len(self.approved))
        batch = writer.day_batch_sha256(self.batch(days), **self.scope)
        return j.Request(
            "test",
            attempt,
            **self.scope,
            days=days,
            base=self.base,
            legacy=self.legacy,
            days_sha256=batch,
            before=None if self.raw is None else pin(self.raw),
        )

    def send(self, days):
        request = self.request(days)
        expected = request.digest()
        self.approved.append((request.attempt, expected))
        self.head = self.recorder.publish(request, expected=expected)
        assert self.head.approvals == tuple(self.approved)
        after = self.ref.read_bytes()
        self.history.append(
            history.Update(request.attempt, self.base, request.days_sha256, after)
        )
        self.raw = after
        self.base = json.loads(after)["source_sha256"]
        assert self.recorder.entries[-1].update == self.history[-1]

    def target(self, truth=None):
        return reader.Month(
            **self.scope,
            reference=pin(self.raw),
            manifest=self.base,
            legacy=self.legacy,
            ordered_values=oracle.expected_values(truth, self.scope["symbol"])
            if truth is not None
            else "a" * 64,
        )

    def verify_args(self, *, scope="7" * 64, root=None, truth=None):
        target = self.target(truth)
        bound = j.binding(
            self.head, target, self.initial, tuple(self.history), scope=scope
        )
        return dict(
            root=root or self.root,
            log=self.log,
            target=target,
            head=self.head,
            scope=scope,
            expected=bound,
            guard=same,
            read_zip=self.zip.__getitem__,
        )


@pytest.mark.parametrize("origin,schema", [("working", 1), ("flat", 2), ("empty", 2)])
def test_complete_flow(tmp_path, monkeypatch, origin, schema):
    p = Provider(tmp_path)
    days = tuple(p.day(i) for i in range(1, 30))
    edit = p.day(5, 1)
    original = pl.concat(p.batch(days))
    if origin != "empty":
        p.previous(origin, days)
    opts = f.options(tmp_path, monkeypatch, schema, True)
    cold = tmp_path / "vault"
    prior = tmp_path / "prior"
    prior.mkdir()
    (prior / "stable").write_bytes(b"earlier")
    (p.root / "stable").write_bytes(b"earlier")
    old = f.packed.publish_packed_snapshot(cold, "demo", prior, **opts)
    p.send(days[::-1] if origin == "empty" else (days[0],))
    assert p.recorder.initial == p.initial
    assert p.recorder.entries[0].changes == (29 if origin == "empty" else 0)
    p.session()
    p.send((days[2], edit))
    signature = j.payload_info(p.ref)
    p.send((edit, days[2]))
    assert j.payload_info(p.ref) == signature
    truth = _canonical_merge(original, p.batch((edit, days[2])))
    event = f.publish_next(cold, p.root, old, opts, monkeypatch, True)
    targets = (p.target(truth),)
    state = "candidate_visible"
    scope = reader.scope_digest(event, state, targets)
    dest = tmp_path / "restored"
    dest.mkdir(mode=0o700)
    args = p.verify_args(scope=scope, root=dest, truth=truth)
    before = f.native.image(p.log)
    image = f.native.image(p.root)
    with f.native.guard(cold):
        selection = reader.verify_selected(
            cold,
            event,
            dest,
            targets,
            state=state,
            expected_scope=scope,
            guard=same,
            build=True,
        )
        a = j.verify_journal(**args, share=False)
        b = j.verify_journal(**args)
    assert selection["verified_rows"] == a["history"]["final_rows"] == 41760
    assert f.native.image(dest) == image and before == f.native.image(p.log)
    assert a == dict(b, source=a["source"])
    assert (
        b["source"]["checked"]
        == a["source"]["decoded"]
        == (33 if origin == "empty" else 5)
    )
    assert b["source"]["reused"] == (3 if origin == "empty" else 2)
    assert b["unchanged_returns"] == (2 if origin == "working" else 1)
    assert b["returns"] == 3 and b["approval_chain_checked"]
    assert not any(
        b[k]
        for k in (
            "upstream_authenticated",
            "downloader_ledger_verified",
            "deployment_approved",
            "retirement_approved",
        )
    )
    print(
        "INTAKE",
        json.dumps(
            dict(
                origin=origin,
                schema=schema,
                source=b["source"],
                rows=b["history"]["final_rows"],
                restarts=1,
                files=selection["tree"]["files"],
                coverage=b["returns"],
                no_op=b["unchanged_returns"],
                value=targets[0].ordered_values,
                anchor=b["binding"],
            ),
            sort_keys=True,
        ),
    )


def never(*args):
    pytest.fail("unexpected read")


def test_expired_between_archives(tmp_path):
    p = Provider(tmp_path)
    items = p.day(1), p.day(2)
    request = p.request(items)
    calls = []

    def check():
        if calls:
            raise ValueError("expired")

    def get(d):
        calls.append(d)
        return p.zip[d]

    rec = j.Recorder(p.root, p.log, read_zip=get, guard=check)
    with pytest.raises(ValueError, match="expired"):
        rec.publish(request, expected=request.digest())
    assert calls == [items[0].sha256]
    assert not p.ref.exists() and not list(p.log.iterdir())


def test_input_lost_between_replay_archives(tmp_path):
    p = Provider(tmp_path)
    items = p.day(1), p.day(2)
    p.send(items)
    calls = []

    def check():
        if calls:
            raise ValueError("expired")

    def get(d):
        calls.append(d)
        return p.zip[d]

    with pytest.raises(ValueError, match="expired"):
        j.verify_journal(**dict(p.verify_args(), guard=check, read_zip=get))
    assert calls == [items[0].sha256]


def test_no_external_hook_after_source_fence(tmp_path, monkeypatch):
    p = Provider(tmp_path)
    days = tuple(p.day(i) for i in range(1, 30))
    p.send(days)
    truth = pl.concat(p.batch(days))
    checked = []
    original = history.verify_history

    def last(*a, **kw):
        report = original(*a, **kw)
        checked.append(report["history"])
        return report

    def guard():
        if checked:
            # A caller hook at this point can swap even the reference itself.
            raw = p.ref.read_bytes()
            new = p.ref.with_name("other")
            new.write_bytes(raw)
            new.replace(p.ref)

    monkeypatch.setattr(history, "verify_history", last)
    old = j.payload_info(p.ref)
    report = j.verify_journal(**dict(p.verify_args(truth=truth), guard=guard))
    assert checked == [report["history"]["history"]]
    assert j.payload_info(p.ref) == old


def test_admission_precedes_native_writer(tmp_path, monkeypatch):
    p = Provider(tmp_path)
    a, b = p.day(1), p.day(2)
    p.send((a,))
    ok = p.request((a, b))
    monkeypatch.setattr(writer, "publish_spot_days", never)
    before = f.native.image(p.log)
    for bad in (
        replace(ok, attempt="step.0"),
        replace(ok, base="b" * 64),
        replace(ok, before="a" * 64),
        replace(ok, days=(b,)),
        replace(ok, days_sha256="a" * 64),
    ):
        with pytest.raises(ValueError):
            p.recorder.publish(bad, expected=bad.digest())
    with pytest.raises(ValueError):
        p.recorder.publish(replace(ok, days=(b, a)), expected=ok.digest())
    assert f.native.image(p.log) == before


@pytest.mark.parametrize(
    "mode",
    [
        "no-return",
        "short-head",
        "tail-changed",
        "wrong-tip",
        "omit-retry",
        "swap-inputs",
        "rewrite",
        "append",
        "directory",
        "link",
        "alias",
        "unexpected",
        "wrong-mode",
    ],
)
def test_journal_mismatch_before_body_reads(tmp_path, mode):
    p = Provider(tmp_path)
    a, b = p.day(1), p.day(2)
    p.send((a, b))
    prior = p.head
    p.send((b, a))
    args = p.verify_args()
    last = p.log / "02.return.json"
    first = p.log / "01.begin.json"
    if mode == "no-return":
        last.rename(tmp_path / "held")
    elif mode == "short-head":
        args["head"] = prior
    elif mode == "tail-changed":
        last.chmod(0o600)
        last.write_bytes(last.read_bytes()[:-1] + b" ")
        last.chmod(0o400)
    elif mode == "wrong-tip":
        args["head"] = replace(p.head, tip="0" * 64)
    elif mode == "omit-retry":
        for x in ("02.return.json", "02.begin.json"):
            (p.log / x).rename(tmp_path / x)
    elif mode == "swap-inputs":
        args["head"] = replace(p.head, approvals=p.head.approvals[::-1])
    elif mode == "rewrite":
        x = json.loads(first.read_bytes())
        x[2]["days"].reverse()
        first.chmod(0o600)
        first.write_text(json.dumps(x))
        first.chmod(0o400)
    elif mode == "append":
        (p.log / "03.begin.json").write_bytes(first.read_bytes())
    elif mode == "directory":
        p.log.chmod(0o755)
    elif mode == "link":
        other = tmp_path / "outside"
        first.rename(other)
        first.symlink_to(other)
    elif mode == "alias":
        (tmp_path / "extra").hardlink_to(last)
    elif mode == "unexpected":
        (p.log / "other").write_bytes(b"unused")
    elif mode == "wrong-mode":
        first.chmod(0o600)
    with pytest.raises(ValueError):
        j.verify_journal(**dict(args, read_zip=never))
    with pytest.raises(ValueError):
        j.Recorder(p.root, p.log, guard=same, read_zip=never, previous=args["head"])


def test_refuse_tree_overlap_and_mutation(tmp_path):
    p = Provider(tmp_path)
    inner = p.root / "evidence"
    inner.mkdir(mode=0o700)
    for parent, other in ((p.root, p.root), (inner, p.root), (p.root, inner)):
        with pytest.raises(ValueError):
            j.Recorder(parent, other, read_zip=never, guard=same)
    p.send((p.day(1),))
    request = p.request((p.day(1, 1),))
    first = p.log / "01.return.json"
    first.chmod(0o600)
    first.write_bytes(first.read_bytes())
    first.chmod(0o400)
    with pytest.raises(ValueError):
        p.recorder.publish(request, expected=request.digest())
    assert not (p.log / "02.begin.json").exists()


def test_false_guard_no_access(tmp_path):
    p = Provider(tmp_path)
    with pytest.raises(ValueError):
        j.Recorder(p.root, p.log, read_zip=never, guard=lambda: False)
    p.send((p.day(1),))
    opts = p.verify_args()
    with pytest.raises(ValueError):
        j.verify_journal(**dict(opts, guard=lambda: False, read_zip=never))
    with pytest.raises(ValueError):
        j.verify_journal(**dict(opts, scope="e" * 64, read_zip=never))
    assert p.head.tip != opts["expected"]


def test_flat_once_in_exclusive_session(tmp_path, monkeypatch):
    p = Provider(tmp_path)
    day = p.day(1)
    p.previous("flat", (day,))
    calls = []
    hasher = j.stable_payload_hash

    def track(path, meta):
        calls.append((path, meta["inode"]))
        return hasher(path, meta)

    monkeypatch.setattr(j, "stable_payload_hash", track)
    p.send((day,))
    p.send((day,))
    p.send((p.day(1, 1),))
    assert calls == [(p.path, p.path.stat().st_ino)]
    # Same bytes in a new file must not borrow the prior proof.
    replacement = p.path.with_suffix(".copy")
    replacement.write_bytes(p.path.read_bytes())
    replacement.replace(p.path)
    with pytest.raises(ValueError):
        p.send((day,))
    assert not (p.log / "04.begin.json").exists()


def test_evidence_budget_checked_before_zip_or_begin(tmp_path, monkeypatch):
    p = Provider(tmp_path)
    req = p.request((p.day(1),))
    reader = j.Recorder(p.root, p.log, guard=same, read_zip=never)
    monkeypatch.setattr(j, "_LIMIT", 12)
    for _ in range(2):
        with pytest.raises(ValueError, match="evidence length"):
            reader.publish(req, expected=req.digest())
    assert not list(p.log.iterdir()) and not p.ref.exists()


def test_largest_tag_metadata_with_all_days():
    base, _ = source.make_day(1, month="2024-03")
    items = []
    for i in range(1, 32):
        date = f"2024-03-{i:02d}"
        token = replace(
            base.item,
            period=date,
            key=base.item.key.replace("2024-03-01", date),
            etag="𠀀" * 256,
        )
        items.append(source.Day(token, base.sha256))
    req = j.Request(
        "run",
        "one",
        "BTCUSDT",
        "2024-03",
        "f" * 64,
        "b" * 64,
        None,
        "a" * 64,
        tuple(items),
    )
    body = j._begin(req, None, b"x" * 16384)
    assert 96 << 10 < len(body) <= j._LIMIT


def test_evicted_day_and_stable_budget(tmp_path, monkeypatch):
    p = Provider(tmp_path)
    a, b = p.day(1), p.day(2)
    size = max(x.estimated_size() for x in p.tables.values())
    monkeypatch.setattr(writer, "_MAX_BYTES", size + 1)
    read = source.SourceReader(p.zip.__getitem__)
    for day in (a, a, b, b, a):
        assert read.frames((day,), **p.scope)[0].equals(p.tables[day])
    counts = read.counts()
    assert (counts["checked"], counts["decoded"], counts["reused"]) == (5, 3, 2)
    assert counts["retained_days"] == 1 and counts["peak_retained_bytes"] <= size + 1
    with pytest.raises(ValueError, match="batch budget"):
        read.frames((a, b), **p.scope)


def replace_sealed(path, raw):
    copy = path.with_name("new-" + path.name)
    with copy.open("xb") as stream:
        stream.write(raw)
    copy.chmod(0o444)
    copy.replace(path)


def test_starting_claim_is_verified_before_native_writer(tmp_path, monkeypatch):
    from stockagent.data.partitioned_parquet import _digest
    from stockagent.data.tw_public_incremental import table_content_sha256

    p = Provider(tmp_path)
    one, two, three = [p.day(i) for i in (1, 2, 3)]
    p.previous("working", (one, three))
    record = json.loads(p.raw)
    original = p.path.parent / record["source_path"]
    head = original.parent.with_suffix("")
    manifest = json.loads(original.read_bytes())
    claim = manifest["members"][1]
    claim["values_sha256"] = table_content_sha256(p.tables[two].to_arrow())
    del manifest["manifest_sha256"]
    manifest["manifest_sha256"] = _digest(manifest)
    raw = json.dumps(manifest, sort_keys=True).encode()
    generation = original.with_name(
        "generation_" + manifest["manifest_sha256"] + ".json"
    )
    assert not generation.exists()
    replace_sealed(generation, raw)
    replace_sealed(head, raw)
    record["source_path"] = generation.relative_to(p.path.parent).as_posix()
    record["source_sha256"] = p.base = pin(raw)
    p.raw = json.dumps(record, sort_keys=True).encode()
    p.ref.write_bytes(p.raw)
    before = f.native.image(p.root)
    monkeypatch.setattr(writer, "publish_spot_days", never)
    with pytest.raises(ValueError, match="value"):
        p.send((two,))
    assert before == f.native.image(p.root) and not list(p.log.iterdir())


@pytest.mark.parametrize("start", ["empty", "working", "flat"])
def test_unresolved_inner_head_never_consumed(tmp_path, monkeypatch, start):
    p = Provider(tmp_path)
    one, two = p.day(1), p.day(2)
    if start != "empty":
        p.previous(start, (one,))
    # A prior publisher advanced its inner manifest, but its old public
    # reference (possibly absent) is still the owner's approved source.
    write = artifact_io.atomic_write_json

    def stop(dst, *args, **kwargs):
        if dst == p.ref:
            raise OSError("not switched")
        return write(dst, *args, **kwargs)

    with monkeypatch.context() as c:
        c.setattr(artifact_io, "atomic_write_json", stop)
        with pytest.raises(OSError, match="not switched"):
            writer.publish_spot_days(
                p.path,
                [p.tables[two]],
                **p.scope,
                expected_base_sha256=p.base,
                expected_days_sha256=writer.day_batch_sha256(
                    [p.tables[two]], **p.scope
                ),
                before_commit=same,
            )
    before = f.native.image(p.root)
    monkeypatch.setattr(writer, "publish_spot_days", never)
    with pytest.raises(ValueError, match="inner head"):
        p.send((two,))
    assert before == f.native.image(p.root) and not list(p.log.iterdir())


def test_existing_month_admitted_once_per_exclusive_session(tmp_path, monkeypatch):
    p = Provider(tmp_path)
    day = p.day(1)
    p.previous("working", (day,))
    calls = []
    old = history._generation

    def capture(*args, **kwargs):
        result = old(*args, **kwargs)
        calls.append(result[-1])
        return result

    monkeypatch.setattr(history, "_generation", capture)
    p.send((day,))
    p.send((p.day(2),))
    p.send((p.day(2, 1),))
    p.session()
    p.send((day,))
    assert calls == [1, 2]


@pytest.mark.parametrize("phase", ["visible", "recorded"])
@pytest.mark.parametrize("part", ["ref", "flat", "alias", "inner", "manifest", "data"])
def test_no_success_on_post_write_mutation(tmp_path, monkeypatch, phase, part):
    p = Provider(tmp_path)
    day = p.day(1)
    result = []
    native = writer.publish_spot_days

    def run(*args, **kwargs):
        saved = native(*args, **kwargs)
        result.append(saved)
        return saved

    monkeypatch.setattr(writer, "publish_spot_days", run)
    edited = []

    def guard():
        if (
            not result
            or edited
            or (phase == "recorded" and not (p.log / "01.return.json").exists())
        ):
            return
        record = json.loads(p.ref.read_bytes())
        selected = p.path.parent / record["source_path"]
        if part == "ref":
            record["rows"] += 1
            p.ref.write_text(json.dumps(record))
        elif part == "alias":
            j.manifest_path(p.path).write_bytes(b"shadow")
        elif part == "flat":
            p.path.write_bytes(b"unselected")
        elif part == "inner":
            head = selected.parent.with_suffix("")
            replace_sealed(head, head.read_bytes())
        elif part == "manifest":
            replace_sealed(selected, selected.read_bytes())
        else:
            from stockagent.data.partitioned_parquet import ParquetSource

            with ParquetSource(selected) as reader:
                member = reader.members[0]
            replace_sealed(member, member.read_bytes())
        edited.append(part)

    r = j.Recorder(p.root, p.log, guard=guard, read_zip=p.zip.__getitem__)
    req = p.request((day,))
    with pytest.raises((ValueError, OSError)):
        r.publish(req, expected=req.digest())
    assert edited == [part] and len(result) == 1
    assert (p.log / "01.begin.json").exists()
    assert (p.log / "01.return.json").exists() == (phase == "recorded")
    with pytest.raises(ValueError, match="unresolved publication"):
        r.publish(req, expected=req.digest())
    assert len(result) == 1
    with pytest.raises(ValueError, match="unexpected journal entry"):
        p.session()


@pytest.mark.parametrize("change", ["rows", "identity"])
def test_return_metadata_is_bound_to_selected_generation(tmp_path, monkeypatch, change):
    p = Provider(tmp_path)
    day = p.day(1)
    native = writer.publish_spot_days

    def corrupt(*args, **kwargs):
        saved = native(*args, **kwargs)
        raw = json.loads(p.ref.read_bytes())
        if change == "rows":
            raw["rows"] += 1
        else:
            raw["source_identity"]["days"] = [2]
        p.ref.write_text(json.dumps(raw))
        return saved

    monkeypatch.setattr(writer, "publish_spot_days", corrupt)
    with pytest.raises(ValueError):
        p.send((day,))
    assert [f.name for f in p.log.iterdir()] == ["01.begin.json"]
