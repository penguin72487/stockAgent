"""Server-owned dashboard audiences; browser-supplied identity is never authority.

The proxy selects a separate loopback listener after LAN/WireGuard verification.
Each listener has an immutable audience and its own encoded response cache.
"""

from __future__ import annotations

from html.parser import HTMLParser
from ipaddress import ip_address
import re
from typing import Final

PUBLIC_PAGES: Final[tuple[str, ...]] = ("overview", "tw-day-trade", "tw-overnight")
AUDIENCES: Final[frozenset[str]] = frozenset({"public", "member", "owner"})
SHARED_ASSETS: Final[frozenset[str]] = frozenset(
    {
        "/public.css",
        "/public.js",
        "/dashboard-core.css",
        "/dashboard-core.js",
        "/dashboard-responsive.css",
        "/dashboard-acquisition.css",
        "/dashboard-acquisition.js",
        "/time-axis.js",
        "/feature-page-constraints.js",
        "/feature-page-contract.js",
        "/vendor/uplot/uPlot.iife.min.js",
        "/vendor/uplot/uPlot.min.css",
        "/robots.txt",
    }
)
_VOID = frozenset(
    {
        "area",
        "base",
        "br",
        "col",
        "embed",
        "hr",
        "img",
        "input",
        "link",
        "meta",
        "param",
        "source",
        "track",
        "wbr",
    }
)
PERSONAL_RESEARCH_APIS = frozenset(
    "/tw-day-trade/api/" + name
    for name in (
        "research-library",
        "stock-signal-versions",
        "stock-score-attribution",
        "research-features",
        "stock-research",
        "market-research",
        "stock-official-history",
        "stock-profile",
        "market-observations",
    )
)
PERSONAL_RESEARCH_ROUTES = PERSONAL_RESEARCH_APIS | {
    "/tw-day-trade/stock/",
    "/tw-day-trade/market/",
}


def personal_research_reader(*, audience: str, peer: str, headers) -> bool:
    """Trust only the private proxy's owner-VPN or 21FPenguin LAN decision.

    Caddy checks the actual socket against its enrolled LAN subnet or VPN
    device map and replaces all three headers. Never infer a LAN from
    X-Forwarded-For, a browser header alone or any arbitrary RFC1918 peer.
    Local inspection uses the distinct owner loopback origin.
    """
    try:
        if audience != "owner" or not ip_address(peer).is_loopback:
            return False
    except ValueError:
        return False
    if (
        headers.get("Sec-Fetch-Site") == "cross-site"
        and headers.get("Sec-Fetch-Mode") != "navigate"
    ):
        return False
    origins = headers.get_all("Origin", [])
    if origins:
        hosts = headers.get_all("Host", [])
        if (
            len(hosts) != 1
            or len(origins) != 1
            or origins[0].lower()
            not in {"https://" + hosts[0].lower(), "http://" + hosts[0].lower()}
        ):
            return False
    keys = ("X-WireGuard-Identity", "X-WireGuard-Role", "X-WireGuard-Device")
    if not any(
        headers.get(k) is not None
        for k in (
            *keys,
            "Forwarded",
            "X-Forwarded-For",
            "X-Forwarded-Host",
            "X-Forwarded-Proto",
        )
    ):
        # A DNS name resolving to loopback is not the operator's local URL.
        # This also excludes a public web origin using a browser as a proxy.
        host = headers.get_all("Host", [])
        if (
            len(host) != 1
            or re.fullmatch(
                r"(?:localhost|127\.0\.0\.1|\[::1\])(?::[0-9]{1,5})?", host[0], re.I
            )
            is None
        ):
            return False
        return True
    values = [headers.get_all(k, []) for k in keys]
    if any(len(v) != 1 for v in values):
        return False
    ident, role, device = (v[0] for v in values)
    if ident == "trusted-lan":
        return (role, device) == ("owner", "LAN")
    return bool(
        role == "owner"
        and device
        and re.fullmatch(r"(?:[0-9a-f]{16,64}|SHA256:[A-Za-z0-9+/]{43}=?)", ident)
    )


def _audience(*, owner: bool = False, audience: str | None = None) -> str:
    resolved = audience if audience is not None else ("owner" if owner else "public")
    if resolved not in AUDIENCES:
        raise ValueError("unknown dashboard audience")
    return resolved


def permitted_path(
    path: str, *, owner: bool = False, audience: str | None = None
) -> bool:
    resolved = _audience(owner=owner, audience=audience)
    if path in PERSONAL_RESEARCH_ROUTES:
        return resolved == "owner"
    if resolved != "public":
        return (
            True  # The existing exact route/asset registry still rejects unknown paths.
        )
    if (
        path
        in {
            "/",
            "/index.html",
            "/api/overview",
            "/api/access",
            "/healthz",
            "/favicon.ico",
        }
        | SHARED_ASSETS
    ):
        return True
    return path in {"/tw-day-trade", "/tw-overnight"} or path.startswith(
        ("/tw-day-trade/", "/tw-overnight/")
    )


def access_description(
    *, owner: bool = False, audience: str | None = None
) -> dict[str, object]:
    resolved = _audience(owner=owner, audience=audience)
    return {
        "schema_version": 1,
        "audience": resolved,
        "pages": list(PUBLIC_PAGES) if resolved == "public" else "all",
        "private_prices": resolved == "owner",
    }


class _PublicHTML(HTMLParser):
    """Drop source-owned private elements before bytes reach a public client."""

    def __init__(
        self, *, hidden_keys=frozenset({"data-owner-only", "data-personal-research"})
    ) -> None:
        super().__init__(convert_charrefs=False)
        self.parts: list[str] = []
        self.skipped = 0
        self.hidden_keys = hidden_keys

    def handle_starttag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        if self.skipped:
            if tag not in _VOID:
                self.skipped += 1
            return
        if any(key in self.hidden_keys for key, _ in attrs):
            self.skipped = 0 if tag in _VOID else 1
            return
        self.parts.append(self.get_starttag_text())

    def handle_startendtag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        if not self.skipped and not any(key in self.hidden_keys for key, _ in attrs):
            self.parts.append(self.get_starttag_text())

    def handle_endtag(self, tag: str) -> None:
        if self.skipped:
            self.skipped -= 1
        else:
            self.parts.append(f"</{tag}>")

    def handle_data(self, data: str) -> None:
        if not self.skipped:
            self.parts.append(data)

    def handle_entityref(self, name: str) -> None:
        self.handle_data(f"&{name};")

    def handle_charref(self, name: str) -> None:
        self.handle_data(f"&#{name};")

    def handle_comment(self, data: str) -> None:
        if not self.skipped:
            self.parts.append(f"<!--{data}-->")

    def handle_decl(self, decl: str) -> None:
        self.parts.append(f"<!{decl}>")


TW_LOCAL_ASSETS = frozenset({
    "styles.css", "app.js", "presentation.js", "detail-components.js", "chart-renderer.js",
    "published-signals.js", "execution-notifications.js", "live-snapshot.js", "research-candidates.js",
    "research.js", "score-attribution.js", "research-library.js", "research-visuals.js",
    "research-archive.js", "research.css",
})
TW_SHARED_ASSETS = frozenset({
    "dashboard-core.js", "dashboard-core.css", "dashboard-responsive.css", "time-axis.js",
    "vendor/uplot/uPlot.iife.min.js", "vendor/uplot/uPlot.min.css",
    "feature-page-constraints.js", "feature-page-contract.js",
})
_TW_ASSET_ATTR = re.compile(
    rb"""(?P<open><(?:script|link)\b[^<>]*?\s(?:src|href)=(?P<q>["']))(?P<url>[^"'<>?#]+)"""
    rb"""(?:\?v=[A-Za-z0-9_.-]+)?(?P=q)""", re.I)


def tw_shell_assets(html, prefix, version=None):
    """Only sanctioned first-party script/style references in the audience-projected shell."""
    selected = {}
    def select(match):
        try:
            url = match["url"].decode("ascii")
        except UnicodeDecodeError:
            return match[0]
        local = url.removeprefix(prefix)
        shared = url.removeprefix("../") if url.startswith("../") else url.removeprefix("/")
        if local in TW_LOCAL_ASSETS:
            key = ("local", local)
        elif (url.startswith("/") or url.startswith("../")) and shared in TW_SHARED_ASSETS:
            key = ("shared", shared)
        else:
            return match[0]
        if key not in selected:
            selected[key] = version(*key) if version else None
        if version is None:
            return match[0]
        return match["open"] + match["url"] + b"?v=" + selected[key].encode("ascii") + match["q"]
    return _TW_ASSET_ATTR.sub(select, html), tuple(selected)


def tw_asset_version(path, etag):
    digest = etag.removeprefix('"sha256-').removesuffix('"')
    if not re.fullmatch("[0-9a-f]{64}", digest):
        raise ValueError("static asset needs an exact SHA-256")
    return "core-" + digest if path == "dashboard-core.js" else digest[:12]


def public_release_version(code, ui):
    import hashlib
    if not re.fullmatch("[0-9a-f]{64}", code) or (ui is not None and not re.fullmatch("[0-9a-f]{64}",ui)):
        raise ValueError("invalid website generation")
    return hashlib.sha256(("public-portal-v1:"+code+":"+ui).encode("ascii")).hexdigest() if ui else code


def project_html(
    body: bytes,
    *,
    owner: bool = False,
    audience: str | None = None,
    core_version: str | None = None,
    stock_research: bool = False,
) -> bytes:
    resolved = _audience(owner=owner, audience=audience)
    if core_version is not None and not re.fullmatch(
        r"[A-Za-z0-9_.-]{1,80}", core_version
    ):
        raise ValueError("invalid dashboard core asset version")
    text = body.decode("utf-8")
    if "</head>" not in text:
        return body
    if (
        resolved == "public"
        or resolved == "member"
        and "data-personal-research" in text
    ):
        parser = (
            _PublicHTML()
            if resolved == "public"
            else _PublicHTML(hidden_keys={"data-personal-research"})
        )
        parser.feed(text)
        parser.close()
        text = "".join(parser.parts)
    if resolved == "public":
        text = text.replace(
            'id="page-title">資料與抓取總覽', 'id="page-title">台股策略總覽'
        )
        text = text.replace(
            "查看所有來源的抓取狀態、進度與配額；策略模擬另列於下方。公開唯讀，不呼叫供應商 API。",
            "查看台股當沖與隔日沖的策略狀態、訊號及模擬交易。公開唯讀，報價依現有公開設定顯示。",
        )
    # The gateway supplies the actual shared asset content identity, including
    # unchanged page shells. A fixed override would pin every future release
    # to an old immutable browser/CDN entry despite a page's new version.
    if core_version is not None:
        text = re.sub(
            r"(dashboard-core\.js\?v=)[A-Za-z0-9_.-]+",
            lambda match: match[1] + core_version,
            text,
        )
    capability = (
        '<meta name="stockagent-stock-research" content="v1">\n'
        if stock_research and resolved == "owner"
        else ""
    )
    text = text.replace(
        "</head>",
        f'<meta name="stockagent-audience" content="{resolved}">\n{capability}</head>',
        1,
    )
    return text.encode("utf-8")
