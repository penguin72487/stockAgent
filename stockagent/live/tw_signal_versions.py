"""Compact, private publication receipts; no input tensors or ledger dependency."""
from __future__ import annotations

from datetime import datetime
from contextlib import contextmanager
from functools import lru_cache
import fcntl
import os
from pathlib import Path
import re

from .score_attribution_store import read_object, revision_directory, write_private_json
from .public_dashboards import public_paper_signal_key


CONTRACT = "tw_model_publication_v1"
CLOSE_LATEST = "latest_close_only"
ARCHIVE_PHASES = frozenset({"opening", "preopen", "futures_preopen"})
LIMIT = 8192
_LINK_PREFIX = ".tw-opening-version-v1-"


def clock(value):
    stamp = datetime.fromisoformat(value)
    if stamp.utcoffset() is None:
        raise ValueError("publication clock needs an offset")
    return stamp


def close_head(root: Path, market: str) -> Path:
    revision_directory(root, market, "2000-01-01", "0" * 32)
    return root / "close_latest" / (market + ".json")


def version_path(root: Path, market: str, session: str, phase: str, key: str) -> Path:
    revision_directory(root, market, session, key)
    if phase not in ARCHIVE_PHASES:
        raise ValueError("phase has no retained version history")
    return root / "publication_versions" / session / market / phase / (key + ".json")


def _identity(root: Path, receipt: dict):
    market, day, session, phase, key = (receipt[name] for name in ("market", "day", "session", "phase", "key"))
    revision_directory(root, market, day, key)
    revision_directory(root, market, session, key)
    if (receipt["contract"] != CONTRACT or phase not in ARCHIVE_PHASES | {"close"} or
            not (market == "tw_day_trade" or market.startswith("tw_day_trade_"))):
        raise ValueError("invalid publication receipt")
    signal = receipt["signal_id"]
    sidecar = Path(receipt["summary_path"])
    if (not isinstance(signal, str) or not signal or Path(signal).name != signal or signal in {".", ".."}
            or not sidecar.is_absolute() or len(sidecar.parents) < 3 or ".." in sidecar.parts or sidecar.name != "summary.json" or
            sidecar.parent.name != signal or key != public_paper_signal_key({
                "market": market, "session_date": day, "signal_id": signal})):
        raise ValueError("invalid publication artifact identity")
    if sidecar != _owned_member(sidecar.parents[2], receipt):
        raise ValueError("artifact location differs from its original as-of clock")
    if receipt.get("revision") is not None and (type(receipt["revision"]) is not int or receipt["revision"] < 0):
        raise ValueError("invalid publication revision")
    published = clock(receipt["published_at"])
    return market, day, session, phase, key, published


def _owned_member(owner, row):
    day = row["day"]
    component = row.get("artifact_asof",day)
    if component != day:
        if (not isinstance(component,str) or not component.startswith(day) or not re.fullmatch(
                r"\d{4}-\d{2}-\d{2}[T ]\d{2}:\d{2}:\d{2}(?:\.\d{1,9})?(?:Z|[+-]\d{2}:\d{2})?",component)
                or datetime.fromisoformat(component).date().isoformat() != day):
            raise ValueError("invalid original as-of path component")
    return owner / component / row["signal_id"] / "summary.json"


def publication_receipt(summary: dict, summary_path: Path, phase: str, pointer: dict) -> dict:
    """Make a small index row from an accepted publisher callback, never from a directory scan."""
    market, signal = summary["market"], summary["signal_id"]
    raw_asof = str(summary["asof_date"])
    day = raw_asof[:10]
    path = Path(pointer["summary_path"]).absolute()
    if (pointer["market"] != market or pointer["signal_id"] != signal or path != summary_path.absolute()
            or Path(pointer["execution_weights_path"]).absolute() != path.with_name("execution_weights.json")):
        raise ValueError("publication members do not identify the same version")
    if len(path.parents) < 3 or path.parents[1].name not in (raw_asof,day):
        raise ValueError("artifact directory differs from the native summary as-of")
    if phase == "opening":
        if "reference_evidence" in pointer or summary.get("counterfactual_official_open_session"):
            raise ValueError("an opening version must be a committed live signal")
        session = day
        # The timestamp of the native writer inside its per-mode commit lease.
        # Only a successful head is evidence; this clock is not a post-fsync latency.
        published = pointer.get("publication_clock_at") or summary["execution_pointer_written_at"]
        if clock(published) < clock(pointer["artifact_published_at"]):
            raise ValueError("execution head precedes its artifact")
    else:
        from .tw_day_trade_daily_references import validate_reference
        session = validate_reference(pointer, summary, phase=phase).session_date
        published = pointer["reference_evidence"]["published_at"]
    row = {"contract": CONTRACT, "market": market, "day": day, "session": session, "phase": phase,
           "key": public_paper_signal_key({"market": market, "session_date": day, "signal_id": signal}),
           "signal_id": signal, "summary_path": str(path), "artifact_asof":path.parents[1].name, "published_at": published,
           "revision": (summary.get("opening_signal_revision") or {}).get("index") if phase == "opening" else None}
    if phase != "opening":
        row["reference_commit"] = pointer
    return row


@lru_cache(maxsize=48)
def _selector_path(config, identity):
    from .market_config import load_market_config
    from .score_attribution_store import generation
    path = load_market_config(config).model_selection_path
    if generation(config) != identity:
        raise ValueError("market registration changed during selection")
    return config.parent / path if path else None


def _market_root(repo, config, identity, market):
    from .score_attribution_store import generation
    selector = _selector_path(config, identity)
    return _resolved_market_root(repo, config, identity, market, selector, generation(selector) if selector else None)


@lru_cache(maxsize=48)
def _resolved_market_root(repo, config, identity, market, selector, selected_generation):
    from .market_config import load_market_config, resolved_live_output_dir
    from .score_attribution_store import generation
    cfg = load_market_config(config)
    if (generation(config) != identity or (selector and generation(selector) != selected_generation)
            or cfg.market != market or cfg.market_type != "tw"
            or not cfg.enabled or not cfg.day_trade_simulation_enabled):
        raise ValueError("not the registered live TW day-trading mode")
    return (repo / resolved_live_output_dir(cfg)).resolve(strict=True)


def index_committed_signal(repo: Path, summary: dict, artifact: Path, phase: str, pointer: dict) -> bool:
    """No private/bench/replay candidate may enter the registered producer's history."""
    from .score_attribution_store import attribution_root, generation
    row = publication_receipt(summary, artifact, phase, pointer)
    vault = attribution_root(repo)
    _identity(vault, row)
    config = repo / "services/discord_bot/markets" / (row["market"] + ".yaml")
    try:
        cfg_root = _market_root(repo, config, generation(config), row["market"])
    except FileNotFoundError:
        return False
    folder = cfg_root if phase == "opening" else cfg_root / "daily_references" / (
        "rolling_close" if phase == "close" else phase)
    if Path(row["summary_path"]).resolve(strict=True) != _owned_member(folder,row):
        return False
    return commit_publication(vault, row)


def recover_committed_opening(repo: Path, mode_root: Path, prior: dict):
    """Repair the one crash gap from a previously visible native head, not an orphan summary."""
    from .score_attribution_store import attribution_root, generation
    row = prior.get("publication_version")
    if not isinstance(row, dict):
        return
    vault = attribution_root(repo)
    m, day, session, phase, key, _ = _identity(vault, row)
    if (phase != "opening" or day != session or prior.get("market") != m or
            prior.get("signal_id") != row["signal_id"] or Path(prior["summary_path"]).absolute() != Path(row["summary_path"])
            or prior.get("publication_clock_at") != row["published_at"]):
        raise ValueError("head differs from embedded version")
    local = _spool_path(mode_root, session, key)
    if local.is_file() and not local.is_symlink():
        return
    path = version_path(vault, m, session, phase, key)
    if path.is_file() and not path.is_symlink():
        return  # Normal path: no YAML, artifact decoding or disk write.
    cfg = repo / "services/discord_bot/markets" / (m + ".yaml")
    if not cfg.is_file() or _market_root(repo, cfg, generation(cfg), m) != mode_root.resolve(strict=True):
        return
    if Path(row["summary_path"]).resolve(strict=True) != _owned_member(mode_root.resolve(strict=True),row):
        raise ValueError("unregistered execution artifact")
    commit_publication(vault, row)


def _spool_path(owner, session, key):
    # Callers verify the canonical day and opaque key before constructing a path.
    return owner / (_LINK_PREFIX + session + "-" + key + ".json")


def link_published_opening(head: Path, pointer: dict):
    """Called AFTER the successful rename, BEFORE the publisher's single existing directory fsync."""
    row = pointer["publication_version"]
    m, day, session, phase, key, _ = _identity(head.parent, row)
    if (head.name != "latest_signal.json" or phase != "opening" or session != day or
            pointer["market"] != m or pointer["signal_id"] != row["signal_id"] or
            pointer.get("publication_clock_at") != row["published_at"]):
        raise ValueError("invalid committed opening identity")
    link = _spool_path(head.parent,session,key)
    try:
        os.link(head,link,follow_symlinks=False)
    except FileExistsError:
        if read_object(link,65536).get("publication_version") != row:
            raise ValueError("immutable opening version collision")


def _registered_owner(vault, market):
    from .score_attribution_store import attribution_root, generation
    if len(vault.parents) < 3 or attribution_root(repo := vault.parents[2]) != vault:
        return None
    config = repo/"services/discord_bot/markets"/(market+".yaml")
    try:
        return _market_root(repo,config,generation(config),market)
    except FileNotFoundError:
        return None


def _pointer_version(vault,owner,pointer,market,session,key=None):
    row = pointer["publication_version"]
    m, day, s, phase, k, _ = _identity(vault,row)
    if ((m,s,phase) != (market,session,"opening") or day!=session or (key is not None and key!=k)
            or pointer.get("signal_id") != row["signal_id"] or pointer.get("market") != m
            or pointer.get("publication_clock_at") != row["published_at"]
            or Path(pointer["summary_path"]).absolute() != Path(row["summary_path"])
            or Path(row["summary_path"]).resolve() != _owned_member(owner,row)):
        raise ValueError("retained native head does not prove this registered version")
    return row


def pending_opening_links(repo):
    """At most the enrolled paper modes; never traverse historical signal payloads."""
    from .market_config import enabled_day_trade_markets
    from .score_attribution_store import attribution_root
    root = attribution_root(repo)
    for market in enabled_day_trade_markets(repo/"services/discord_bot/markets"):
        owner = _registered_owner(root,market)
        if owner is None:
            continue
        try:
            current = (owner/"latest_signal.json").stat()
            for link in owner.glob(_LINK_PREFIX+"*.json"):
                try: stat = link.lstat()
                except FileNotFoundError: continue
                if not os.path.samestat(current,stat):
                    yield market
                    break
        except FileNotFoundError:
            continue


def archive_opening_links(root, market, *, limit=128):
    """Off-session only. Preserve the exact published pointer and move only its staging name."""
    import errno
    from itertools import islice
    from downloader.artifact_io import atomic_write_bytes
    owner = _registered_owner(root,market)
    if owner is None:
        return 0
    archived = 0
    # Match the authoritative writer's lock; competing publication always wins
    # over optional packing. Never touch the actively visible head's inode.
    try:
        with _lease(owner/".publication.lock",fcntl.LOCK_EX|fcntl.LOCK_NB):
            head = owner/"latest_signal.json"
            if not head.is_file() or head.is_symlink():
                return 0
            for link in islice(owner.glob(_LINK_PREFIX+"*.json"),limit+1):
                if archived >= limit:
                    break
                if link.is_symlink() or not link.is_file() or link.samefile(head):
                    continue
                pointer = read_object(link,65536)
                row = pointer["publication_version"]
                if row.get("market") != market:
                    continue
                _, _, session, phase, key, _ = _identity(root,row)
                if phase != "opening" or _spool_path(owner,session,key) != link:
                    raise ValueError("unproven opening spool filename")
                _pointer_version(root,owner,pointer,market,session,key)
                path = version_path(root,market,session,phase,key)
                if path.parent.resolve() != path.parent:
                    raise ValueError("redirected opening archive")
                path.parent.mkdir(parents=True,mode=0o700,exist_ok=True)
                with _lease(path.parent/".commit.lock",fcntl.LOCK_EX):
                    if not path.exists():
                        # Keep exact native bytes, including all original clocks.
                        # Never relax permissions just to obtain a hardlink.
                        if link.stat().st_mode & 0o077:
                            atomic_write_bytes(path,link.read_bytes(),durable=True,mode=0o600)
                        else:
                            try:
                                os.link(link,path,follow_symlinks=False)
                            except OSError as error:
                                if error.errno != errno.EXDEV:
                                    raise
                                atomic_write_bytes(path,link.read_bytes(),durable=True,mode=0o600)
                    if read_object(path,65536) != pointer:
                        if read_object(path,65536) == row:
                            continue  # Legacy compact row: retain the full native proof as well.
                        raise ValueError("opening archive collision")
                    _sync_directory(path.parent)
                if path.read_bytes() != link.read_bytes():
                    raise ValueError("opening archive bytes changed")
                link.unlink()
                archived += 1
            if archived:
                _sync_directory(owner)
    except BlockingIOError:
        pass
    return archived


def _sync_directory(directory):
    fd = os.open(directory,os.O_RDONLY|os.O_DIRECTORY)
    try: os.fsync(fd)
    finally: os.close(fd)


def _live_head(vault, market, session, phase, *, seen=()):
    """Read-only repair of the current view during an interrupted index commit."""
    from .score_attribution_store import attribution_root, generation
    from .tw_day_trade_daily_references import REFERENCE_HEADS
    if len(vault.parents) < 3 or attribution_root(repo := vault.parents[2]) != vault:
        return None
    revision_directory(vault, market, session, "0"*32)
    config = repo/"services/discord_bot/markets"/(market+".yaml")
    try:
        parent = _market_root(repo, config, generation(config), market)
        head = parent / ("latest_signal.json" if phase == "opening" else REFERENCE_HEADS[phase])
        witness = generation(head)
        pointer = read_object(head, 65536)
        if phase == "opening":
            row = pointer.get("publication_version")
            if not isinstance(row, dict):
                return None
            if row.get("key") in seen:
                return None
            expected = _owned_member(parent,row)
            if (pointer.get("signal_id") != row["signal_id"] or pointer.get("market") != market
                    or pointer.get("publication_clock_at") != row["published_at"] or
                    Path(pointer["summary_path"]).absolute() != Path(row["summary_path"])):
                return None
        else:
            if (pointer.get("reference_evidence") or {}).get("session_date") != session:
                return None
            p = Path(pointer["summary_path"])
            path_root = parent/"daily_references"/("rolling_close" if phase == "close" else phase)
            if not p.is_relative_to(path_root) or p.resolve(strict=True) != p:
                return None
            inferred_key = public_paper_signal_key({"market":market,"session_date":p.parents[1].name[:10],
                                                     "signal_id":pointer["signal_id"]})
            if inferred_key in seen:
                return None
            summary = read_object(p, 16*1024**2)
            row = publication_receipt(summary,p,phase,pointer)
            expected = _owned_member(path_root,row)
        m, _, s, p, _, _ = _identity(vault,row)
        if ((m,s,p) == (market,session,phase) and Path(row["summary_path"]).resolve(strict=True) == expected
                and generation(head) == witness):
            return row
    except (OSError, TypeError, ValueError, KeyError):
        pass
    return None


def close_artifact_root(receipt: dict) -> Path | None:
    """A disposable producer namespace, never a legacy/source directory."""
    path = Path(receipt["summary_path"])
    if (receipt.get("phase") != "close" or len(path.parents) < 5
            or path.parents[2].name != "rolling_close" or path.parents[3].name != "daily_references"
            or path != _owned_member(path.parents[2],receipt)):
        return None
    return path.parents[4]


def read_version(root: Path, market: str, session: str, phase: str, key: str) -> dict:
    revision_directory(root, market, session, key)
    path = close_head(root, market) if phase == "close" else version_path(root, market, session, phase, key)
    try:
        if path.resolve(strict=True) != path:
            raise ValueError("redirected publication receipt")
        original = read_object(path,65536)
        row = original.get("publication_version",original)
        if not isinstance(row,dict):
            raise ValueError("invalid stored publication")
        if row is not original and (phase != "opening" or original.get("market") != market
                or original.get("signal_id") != row.get("signal_id")
                or Path(original["summary_path"]).absolute() != Path(row["summary_path"])
                or original.get("publication_clock_at") != row.get("published_at")):
            raise ValueError("stored head differs from its publication record")
    except FileNotFoundError:
        if phase == "opening" and (owner := _registered_owner(root,market)) is not None:
            try:
                return _pointer_version(root,owner,read_object(_spool_path(owner,session,key),65536),market,session,key)
            except FileNotFoundError:
                pass
        current = _live_head(root,market,session,phase)
        if current is not None and current["key"] == key:
            return current
        raise
    m, _, s, p, k, _ = _identity(root, row)
    if phase == "close" and ((m, s, p, k) != (market, session, phase, key) or not _official_close_head(row)):
        current = _live_head(root,market,session,phase)
        if current is not None and current["key"] == key:
            return current
        raise FileNotFoundError("not the latest close reference")
    if (m, s, p, k) != (market, session, phase, key):
        raise ValueError("publication receipt location does not match its identity")
    return row


def version_rows(root: Path, market: str, session: str, phase: str):
    if phase == "close":
        try:
            row = read_object(close_head(root, market), LIMIT)
            yield read_version(root, market, session, phase, row["key"])
        except (OSError, KeyError, ValueError, TypeError):
            if (latest := _live_head(root,market,session,phase)) is not None:
                yield latest
        return
    folder = version_path(root, market, session, phase, "0" * 32).parent
    # Compact metadata only. Caller selects a page; no weights are opened here.
    seen = set()
    for path in folder.glob("*.json"):
        try:
            row = read_version(root, market, session, phase, path.stem)
            seen.add(row["key"])
            yield row
        except (OSError, KeyError, ValueError, TypeError):
            continue
    if phase == "opening" and (owner := _registered_owner(root,market)) is not None:
        prefix = _LINK_PREFIX + session + "-"
        for link in owner.glob(prefix+"*.json"):
            key = link.stem[len(prefix):]
            if key in seen:
                continue
            try:
                row = _pointer_version(root,owner,read_object(link,65536),market,session,key)
                seen.add(key)
                yield row
            except (OSError,KeyError,ValueError,TypeError):
                continue
    # Cheap metadata for opening; references only need the summary if the
    # canonical head's ID has no compact receipt (handled in _live_head).
    if (current := _live_head(root,market,session,phase,seen=seen)) is not None:
        yield current


def commit_publication(root: Path, receipt: dict) -> bool:
    """Index only after the authoritative pointer commits; no model, tensor or fill I/O."""
    market, _, session, phase, key, published = _identity(root, receipt)
    if root.resolve() != root:
        raise ValueError("redirected publication vault")
    if phase != "close":
        path = version_path(root, market, session, phase, key)
        # Same-key concurrent writes must never overwrite different evidence.
        if path.parent.resolve() != path.parent:
            raise ValueError("redirected publication folder")
        path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
        with _lease(path.parent / ".commit.lock", fcntl.LOCK_EX):
            if path.exists() or path.is_symlink():
                if read_version(root, market, session, phase, key) != receipt:
                    raise ValueError("publication receipt identity collision")
            else:
                write_private_json(path, receipt)
        return True
    market_root = close_artifact_root(receipt)
    if market_root is None:  # compatibility with older close producers/fixtures
        return False
    path = close_head(root, market)
    if path.parent.resolve() != path.parent:
        raise ValueError("redirected close publication folder")
    path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
    with _lease(path.with_suffix(".lock"), fcntl.LOCK_EX):
        try:
            existing = read_object(path, LIMIT)
        except FileNotFoundError:
            existing = None
        if existing is not None:
            left = _identity(root, existing)
            if left[0] != market or left[3] != "close" or close_artifact_root(existing) is None:
                raise ValueError("invalid previous close head")
            if existing == receipt:
                return _official_close_head(receipt)
            if (session, published) <= (left[2], left[5]):
                return False
        try:
            head = read_object(market_root / "latest_close_reference.json", 65536)
        except FileNotFoundError:
            return False
        if (head.get("signal_id") != receipt["signal_id"] or head.get("summary_path") != receipt["summary_path"]
                or head.get("market") != market or head.get("reference_evidence", {}).get("session_date") != session):
            return False
        if existing is not None:
            folder = root / "close_retiring" / market
            if folder.resolve() != folder:
                raise ValueError("redirected close retirement folder")
            # Write-ahead proof: a failure before switching the pointer cannot
            # retire a version that is still current.
            write_private_json(folder / (left[4] + ".json"), existing)
        write_private_json(path, receipt)
        return True


@contextmanager
def _lease(path, flags):
    if path.parent.resolve(strict=True) != path.parent:
        raise ValueError("redirected publication control")
    fd = os.open(path, os.O_NOFOLLOW | os.O_CREAT | os.O_RDWR, 0o600)
    try:
        import stat
        if not stat.S_ISREG(os.fstat(fd).st_mode):
            raise ValueError("invalid publication lock")
        fcntl.flock(fd, flags)
        yield
    finally:
        os.close(fd)


def is_current_close(root: Path, market: str, day: str, key: str) -> bool:
    try:
        row = read_object(close_head(root, market), LIMIT)
        m, d, _, phase, k, _ = _identity(root, row)
        return (m, d, phase, k) == (market, day, "close", key) and _official_close_head(row)
    except (OSError, KeyError, TypeError, ValueError):
        return False


def _official_close_head(row):
    market_root = close_artifact_root(row)
    if market_root is None:
        return False
    head = read_object(market_root / "latest_close_reference.json", 65536)
    return (head.get("market"), head.get("signal_id"), head.get("summary_path"),
            head.get("reference_evidence", {}).get("session_date")) == (
                row["market"], row["signal_id"], row["summary_path"], row["session"])


def rolling_input_root(root, market, day, key):
    revision_directory(root, market, day, key)
    return root / "rolling_close_inputs" / market / key


def rolling_object_owner(row):
    return {"contract": CLOSE_LATEST, "market": row["market"], "day": row["day"], "key": row["key"]}


def _is_private_input_tree(path, owned):
    import re
    import stat
    if read_object(path / ".owner.json", LIMIT) != owned:
        return False
    revision = Path("revisions", owned["day"], owned["market"], owned["key"])
    directories = {Path("."), Path("input_bases"), Path("factorized"), revision, *revision.parents}
    count = 0
    dev = path.stat().st_dev
    for parent, dirs, files in os.walk(path, followlinks=False):
        where = Path(parent)
        for name in dirs + files:
            member = where / name
            relative = member.relative_to(path)
            info = member.lstat()
            count += 1
            if count > 24000 or info.st_dev != dev:
                return False
            if stat.S_ISDIR(info.st_mode):
                if relative not in directories or member.is_mount():
                    return False
            elif not stat.S_ISREG(info.st_mode):
                return False
            elif relative == Path(".owner.json"):
                pass
            elif relative.parent == Path("input_bases") and re.fullmatch(r"[0-9a-f]{64}\.npy", name):
                pass
            elif relative.parent == Path("factorized") and re.fullmatch(r"[0-9a-f]{64}\.json", name):
                pass
            elif relative.parent == revision and (name in {"capture.json", "input.json", "group_index.json",
                    "group_projection.json", "progress.json", "reference.json"} or
                    re.fullmatch(r"stock_[0-9a-f]{64}(?:\.status)?\.json", name)):
                pass
            else:
                return False
    return True


@contextmanager
def close_input_use(root, market, day, key):
    """Readers and long-running workers don't hold the publication lock."""
    path = close_head(root, market)
    if not path.is_file():
        yield False
        return
    with _lease(path.with_suffix(".use.lock"), fcntl.LOCK_SH):
        yield is_current_close(root, market, day, key)


def _retire_owned_tree(path: Path, *, verifier):
    """Only the exact newly managed version; symlinks and unexpected files are retained."""
    import shutil
    if path.is_symlink() or path.resolve() != path:
        raise ValueError("redirected rolling close directory")
    if not path.exists():
        return
    if not path.is_dir() or path.is_mount() or not shutil.rmtree.avoids_symlink_attacks or not verifier(path):
        raise ValueError("unproven rolling close directory")
    shutil.rmtree(path)


def retire_superseded_closes(root: Path, market: str, *, limit=32):
    """Never sweep a producer tree. Only exact old head IDs with write-ahead proof qualify."""
    from itertools import islice
    folder = root / "close_retiring" / market
    path = close_head(root, market)
    if not folder.is_dir() or not path.is_file():
        return 0
    if folder.resolve(strict=True) != folder:
        raise ValueError("redirected retirement folder")
    retired = 0
    first = read_object(path,LIMIT)
    checked = _identity(root, first)
    owner_root = close_artifact_root(first)
    if checked[0] != market or checked[3] != "close" or owner_root is None or owner_root.resolve() != owner_root:
        raise ValueError("invalid retained close owner")
    try:
        # Always acquire the canonical publisher's lease before the private
        # head lease, in the same order as reference crash recovery.
        with _lease(owner_root/".publication.lock", fcntl.LOCK_EX | fcntl.LOCK_NB), \
                _lease(path.with_suffix(".use.lock"), fcntl.LOCK_EX | fcntl.LOCK_NB), \
                _lease(path.with_suffix(".lock"), fcntl.LOCK_EX):
            current = read_object(path, LIMIT)
            m, _, _, phase, _, _ = _identity(root, current)
            if m != market or phase != "close" or close_artifact_root(current) != owner_root or not _official_close_head(current):
                return 0
            for marker in islice(folder.glob("*.json"), limit):
                old = read_object(marker, LIMIT)
                m, day, session, phase, key, published = _identity(root, old)
                if (marker.stem != key or m != market or phase != "close" or key == current["key"]
                        or close_artifact_root(old) != close_artifact_root(current)
                        or (session, published) >= (current["session"], clock(current["published_at"]))):
                    continue
                owned = rolling_object_owner(old)
                def original(p):
                    files = list(p.iterdir())
                    allowed = {"summary.json", "execution_weights.json", "target_weights.parquet", "rebalance.parquet",
                               "decision_explanations.parquet", "target_positions.md", "rebalance.md", "decision_explanations.md",
                               "decision_report.md", "model_explanation.json", "discord_message.md"}
                    if not all(f.is_file() and not f.is_symlink() and f.name in allowed for f in files):
                        return False
                    summary = read_object(p / "summary.json", 16 * 1024**2)
                    asof = str(summary.get("asof_date"))
                    return ((summary.get("market"), summary.get("signal_id"), asof[:10]) == (
                        m, old["signal_id"], day) and old.get("artifact_asof",day) in (day,asof))
                _retire_owned_tree(rolling_input_root(root,m,day,key),
                    verifier=lambda p: _is_private_input_tree(p, owned))
                _retire_owned_tree(Path(old["summary_path"]).parent, verifier=original)
                marker.unlink()
                retired += 1
    except BlockingIOError:
        pass  # A packet is still reading it; a later maintenance tick retries.
    return retired
