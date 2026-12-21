"""Verify the release served to an already-observed public browser document.

This does not navigate, re-fetch assets, or advance the local accepted Git ref.
Response bodies are inspected after paint sampling, not on the timing path.
"""
from __future__ import annotations

from hashlib import sha256
from functools import lru_cache
import json
import re
import subprocess
from urllib.parse import urlsplit

from scripts.record_public_dashboard_version import REF, published_manifest
from stockagent.live.dashboard_access import tw_asset_version


# The four scheduled observers share the public ingress, never the owner host.
PUBLIC_TW_URL = "https://penguin72487.com/tw-day-trade/"


def scheduled_opening_url(session_date: str) -> str:
    # The last old observation was armed on the morning before cutover.
    if session_date <= "2026-12-21":
        return "https://penguin72487.dpdns.org/tw-day-trade/"
    return PUBLIC_TW_URL


def accepted_commit(root):
    result = subprocess.run(["git", "-C", str(root), "rev-parse", "--verify", REF + "^{commit}"],
                            capture_output=True, check=True, timeout=3)
    value = result.stdout.decode("ascii").strip()
    if not re.fullmatch(r"(?:[0-9a-f]{40}|[0-9a-f]{64})", value):
        raise ValueError("invalid accepted commit")
    return value


@lru_cache(maxsize=8)
def read_release_at_commit(root, commit):
    if not isinstance(commit,str) or not re.fullmatch(r"(?:[0-9a-f]{40}|[0-9a-f]{64})", commit):
        raise ValueError("immutable release lookup needs an exact commit")
    result = subprocess.run(["git", "-C", str(root), "show", commit + ":release.json"],
                            capture_output=True, check=True, timeout=3)
    if len(result.stdout) > 32768:
        raise ValueError("invalid release manifest size")
    obj = json.loads(result.stdout)
    canonical = published_manifest(*(obj[key] for key in ("source_sha256", "source_bundle_sha256", "git_source_base",
        "public_template_sha256", "public_asset_sha256", "ui_source_sha256")))
    if any(obj.get(key) != value for key, value in canonical.items()):
        raise ValueError("invalid accepted release manifest")
    return {"commit": commit, "code": canonical["public_release_version"], "ui": canonical["ui_source_sha256"],
            "assets": canonical["public_asset_sha256"]}


def pin_accepted_release(root):
    return read_release_at_commit(root, accepted_commit(root))


def compare_release(pinned, final_commit, *, shell, api_versions, meta_ui, assets, problems, navigations):
    """Only hashes from the actual tab qualify. Other tabs or subsequent GETs cannot fill a gap."""
    issues = set(problems)
    expected = (pinned["code"], pinned["ui"])
    if pinned["commit"] != final_commit:
        issues.add("accepted_git_ref_moved")
    if type(navigations) is not int or navigations != 0:
        issues.add("document_continuity_unverified")
    if tuple(shell) != expected or meta_ui != expected[1]:
        issues.add("shell_or_meta_mismatch")
    if set(api_versions) != {expected}:
        issues.add("public_api_missing_or_mixed")
    missing = sorted(pinned["assets"].keys() - assets.keys())
    incorrect = sorted(name for name, digest in assets.items() if digest != pinned["assets"].get(name))
    if missing or incorrect:
        issues.add("asset_manifest_mismatch")
    return {"contract": "same_document_accepted_public_release_v1", "verified": not issues,
            "git_ref": REF, "accepted_commit_at_arm": pinned["commit"], "accepted_commit_at_finish": final_commit,
            "expected_public_version": expected[0], "expected_ui_version": expected[1], "shell_versions": list(shell),
            "meta_ui_version": meta_ui, "api_versions": [list(v) for v in sorted(set(api_versions), key=str)],
            "loaded_asset_sha256": assets, "missing_assets": missing, "mismatched_assets": incorrect,
            "reasons": sorted(issues)}


def verified_commit(proof, *, manifests_in=None):
    if not isinstance(proof, dict):
        return None
    commit, code, ui = (proof.get(k) for k in ("accepted_commit_at_arm", "expected_public_version", "expected_ui_version"))
    if (proof.get("contract") != "same_document_accepted_public_release_v1" or proof.get("verified") is not True
            or proof.get("git_ref") != REF or not isinstance(commit, str) or not re.fullmatch("(?:[0-9a-f]{40}|[0-9a-f]{64})", commit)
            or proof.get("accepted_commit_at_finish") != commit or not all(isinstance(v,str) and re.fullmatch("[0-9a-f]{64}",v) for v in (code,ui))
            or proof.get("shell_versions") != [code,ui] or proof.get("api_versions") != [[code,ui]]
            or proof.get("meta_ui_version") != ui or not proof.get("loaded_asset_sha256")
            or any(proof.get(k) != [] for k in ("reasons","missing_assets","mismatched_assets"))):
        return None
    if manifests_in is not None:
        try:
            pin = read_release_at_commit(manifests_in,commit)
        except (OSError,subprocess.SubprocessError,ValueError,KeyError,TypeError):
            return None
        if (pin["code"] != code or pin["ui"] != ui or proof["loaded_asset_sha256"] != pin["assets"]):
            return None
    return commit


def opening_cdp_release(launch, events, document_id):
    rows = [r for r in events if isinstance(r,dict) and r.get("contract") == "observed_opening_cdp_release_v1"]
    pin = launch.get("accepted_public_release_at_arm")
    if not pin or len(rows) != 1 or not document_id or rows[0].get("document_id") != document_id:
        return {"verified": False, "reasons": ["unverified_opening_document_or_release_witness"]}
    try:
        raw = rows[0]
        issues = set(raw["reasons"])
        if not {"published-signals"} <= set(raw["api_endpoints"]) or not {"status", "live-snapshot"}.intersection(raw["api_endpoints"]):
            issues.add("missing_signal_or_execution_api")
        if any(raw["queries"].get(path) != "v=" + tw_asset_version(path.rsplit("/",1)[-1], '"sha256-'+digest+'"')
               for path,digest in raw["assets"].items()):
            issues.add("asset_url_digest_mismatch")
        return compare_release(pin, launch.get("accepted_public_commit_at_finish"), shell=raw["shell"],
            api_versions=[tuple(v) for v in raw["api_versions"]], meta_ui=raw["meta_ui"], assets=raw["assets"],
            problems=issues, navigations=raw["navigations"])
    except (AttributeError,KeyError,TypeError,ValueError):
        return {"verified": False, "reasons":["malformed_opening_document_release_witness"]}


def read_versions(response):
    headers = response.headers
    return (headers.get("x-stockagent-public-version"), headers.get("x-stockagent-ui-version"))


class TopDocumentWatch:
    """A fragment/history API navigation is not a document replacement. Chromium's
    top-frame loader ID changes on reload/redirect/new documents (including the
    same URL), but Page.navigatedWithinDocument does not commit another loader.
    """
    def __init__(self, page, on_change, *, arm_on_first_url=None):
        self._session = page.context.new_cdp_session(page)
        self._notify = on_change
        self._automatic_url = arm_on_first_url
        self.first = self.last = None
        self.changes = None
        self._session.on("Page.frameNavigated", self._frame)
        self._session.send("Page.enable")

    def _arm(self, frame):
        loader = frame.get("loaderId")
        if not isinstance(loader,str) or not loader:
            raise ValueError("top document loader identity unavailable")
        self.first = self.last = loader
        self.changes = 0
        self._notify(0)

    def arm_current(self):
        self._arm(self._session.send("Page.getFrameTree")["frameTree"]["frame"])

    def _frame(self, event):
        frame = event.get("frame") or {}
        if frame.get("parentId"):
            return
        if self.first is None:
            if self._automatic_url is not None and frame.get("url") == self._automatic_url and frame.get("loaderId"):
                self._arm(frame)
            return
        if not frame.get("loaderId"):
            self.changes = None
            self._notify(None)
        elif frame["loaderId"] != self.last:
            self.last = frame["loaderId"]
            if self.changes is not None:
                self.changes += 1
                self._notify(self.changes)

    def evidence(self):
        return {"contract":"chromium_top_document_loader_v1", "armed_loader":self.first,
                "last_loader":self.last, "replacements_after_arm":self.changes}


class SameDocumentRelease:
    def __init__(self, root, url, pinned, *, require_status=False):
        self.root, self.base, self.pinned = root, urlsplit(url), pinned
        self.require_status = require_status
        self.reset()

    def reset(self):
        self.assets, self.api, self.endpoints, self.problems = [], set(), set(), set()

    def observe(self, response):
        url = urlsplit(response.url)
        if (url.scheme, url.netloc) != (self.base.scheme, self.base.netloc):
            return
        prefix = self.base.path.rstrip("/") + "/api/"
        endpoint = url.path.removeprefix(prefix)
        if endpoint in {"status", "published-signals"} and response.status == 200:
            self.endpoints.add(endpoint)
            version = read_versions(response)
            if len(self.api) < 8 or version in self.api:
                self.api.add(version)
            else:
                self.problems.add("too_many_api_generations")
        if url.path in self.pinned["assets"] and response.request.resource_type in {"script", "stylesheet"}:
            if len(self.assets) < 128:
                self.assets.append((url, response))
            else:
                self.problems.add("asset_observation_overflow")

    def finish(self, shell, page, navigations):
        observed = {}
        for url, response in self.assets:
            if response.status != 200:
                self.problems.add("asset_http_status")
                continue
            try:
                body = response.body()
                digest = sha256(body).hexdigest()
                if url.query != "v=" + tw_asset_version(url.path.rsplit("/", 1)[-1], '"sha256-' + digest + '"'):
                    self.problems.add("asset_url_digest_mismatch")
                if observed.setdefault(url.path, digest) != digest:
                    self.problems.add("mixed_asset_generation")
            except Exception as exc:
                self.problems.add("asset_unreadable:" + type(exc).__name__)
        actual = urlsplit(shell.url) if shell is not None else None
        if (actual is None or (actual.scheme, actual.netloc, actual.path) != (self.base.scheme, self.base.netloc, self.base.path)
                or shell.status != 200 or shell.request.resource_type != "document"):
            self.problems.add("public_document_response_unverified")
        meta = page.evaluate('() => document.querySelector(\'meta[name="stockagent-ui-version"]\')?.content ?? null')
        if "published-signals" not in self.endpoints or self.require_status and "status" not in self.endpoints:
            self.problems.add("required_public_api_missing")
        return compare_release(self.pinned, accepted_commit(self.root), shell=read_versions(shell) if shell else (),
            api_versions=self.api, meta_ui=meta, assets=observed, problems=self.problems,
            navigations=navigations() if callable(navigations) else navigations)
