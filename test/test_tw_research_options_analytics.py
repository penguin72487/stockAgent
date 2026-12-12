"""Independent analytic derivatives, original-report coverage and vintage oracles."""

from datetime import datetime
from decimal import Decimal as D
import hashlib
import json
from math import exp, log, sqrt
from statistics import NormalDist
import zipfile

import pytest

from stockagent.live import tw_research_options_analytics as opt


NOW = datetime.fromisoformat("2026-11-26T12:00:00+08:00")
FIELDS = [
    "交易日期",
    "契約",
    "到期月份(週別)",
    "履約價",
    "買賣權",
    "結算價",
    "未沖銷契約數",
    "交易時段",
    "契約到期日",
]


def oracle(f, k, t, s, r, right):
    d = (log(f / k) + s * s * t / 2) / (s * sqrt(t))
    q = 1 if right == "C" else -1
    n = NormalDist()
    return q * exp(-r * t) * (f * n.cdf(q * d) - k * n.cdf(q * (d - s * sqrt(t))))


@pytest.mark.parametrize("right", ["C", "P"])
def test_greeks_are_finite_differences_in_native_units_not_traded_market_sensitivities(
    right,
):
    f, k, t, v = 19100.0, 19300.0, 0.35, 0.38
    p = oracle(f, k, t, v, 0, right)
    actual, reason = opt._sensitivities(f, k, t, p, right)
    assert reason is None and actual["iv_pct"] == pytest.approx(v * 100)

    def px(*, ff=f, tt=t, vv=v, rr=0):
        return oracle(ff, k, tt, vv, rr, right)

    hf = f * 0.0001
    ht = 1e-5
    hs = 1e-5
    hr = 1e-4
    assert actual["delta"] == pytest.approx(
        (px(ff=f + hf) - px(ff=f - hf)) / (2 * hf), rel=2e-6
    )
    assert actual["gamma"] == pytest.approx(
        (px(ff=f + hf) + px(ff=f - hf) - 2 * p) / hf**2, rel=2e-6
    )
    assert actual["theta"] == pytest.approx(
        (px(tt=t - ht) - px(tt=t + ht)) / (2 * ht * 365), rel=2e-6
    )
    assert actual["vega"] == pytest.approx(
        (px(vv=v + hs) - px(vv=v - hs)) / (2 * hs * 100), rel=2e-6
    )
    assert actual["rho"] == pytest.approx(
        (px(rr=hr) - px(rr=-hr)) / (2 * hr * 100), rel=2e-6
    )


def test_point_contract_max_pain_matches_independent_brute_force_and_all_ties():
    import random

    rng = random.Random(137)
    for pairs in [
        [(D("99.5"), 4, 0), (D("100"), 0, 4)],
        *[
            [(D(k), rng.randrange(100), rng.randrange(100)) for k in range(101, 128, 2)]
            for _ in range(10)
        ],
    ]:
        expected = {
            x: sum(c * max(x - k, 0) + p * max(k - x, 0) for k, c, p in pairs)
            for x, _, _ in pairs
        }
        got = {}
        m = opt._pain(pairs, payouts=got)
        assert (
            m["status"] == "verified"
            and got == expected
            and m["payout_points_contracts"] == min(expected.values())
        )
        assert m["strikes"] == [
            float(x) for x, p in expected.items() if p == min(expected.values())
        ]
    assert opt._pain([(D(100), 0, 0)])["status"] == "not_observed"
    assert opt._pain([(D(100), None, 2)])["status"] == "unavailable"


def _line(
    day="2026/11/25",
    k="100",
    right="買權",
    v="8",
    oi="2",
    session="一般",
    expiry="20261216",
    series="202612",
    product="TXO",
):
    return ",".join([day, product, series, k, right, v, oi, session, expiry])


def _fixture(repo, lines, *, captured="2026-11-25T09:00:00Z", zipped=False):
    r = repo / "data_tw_index_options_daily"
    sub = "annual" if zipped else "ranges"
    p = (
        r
        / "raw"
        / sub
        / ("2026_opt.zip" if zipped else "2026-11-01_2026-11-25_TXO.csv")
    )
    p.parent.mkdir(parents=True, exist_ok=True)
    body = ("\r\n".join([",".join(FIELDS), *lines]) + "\r\n").encode("cp950")
    if zipped:
        with zipfile.ZipFile(p, "w") as z:
            z.writestr("2026_opt_11.csv", body)
    else:
        p.write_bytes(body)
    sha = hashlib.sha256(p.read_bytes()).hexdigest()
    rec = {
        "contract": "taifex_option_verified_original_receipts_v1",
        "status": "verified_original_receipts",
        "observed_at_utc": captured,
        "verified_receipt_count": 1,
        "source_receipts": [{"path": str(p), "bytes": p.stat().st_size, "sha256": sha}],
    }
    h = r / "source_acquisition.json"
    h.write_text(json.dumps(rec))
    return p, h


def view(path, **opts):
    return opt.build_option_analytics(
        path, **(dict(asof="2026-11-26", now=NOW, owner=True) | opts)
    )


@pytest.mark.parametrize("zipped", [False, True])
def test_receipt_bound_native_trade_days_market_scope_and_pagination(tmp_path, zipped):
    p, h = _fixture(
        tmp_path,
        [
            _line(),
            _line(right="賣權", v="6", oi="3"),
            _line(session="盤後", oi="900"),
            _line(product="OTHER", oi="820"),
            _line(day="2026/11/5"),
            _line(day="2026/11/5", right="賣權", v="6"),
        ],
        zipped=zipped,
    )
    first = view(tmp_path)
    other = view(tmp_path, cursor=first["next_cursor"])
    assert (
        first["status"] == "verified"
        and len(first["rows"]) == 2
        and all(x["forward"] == 102 for x in first["rows"])
    )
    assert first["days"][0]["expiries"][0]["oi_by_strike"] == [
        {"strike": 100.0, "call_oi": 2, "put_oi": 3, "payout_points_contracts": 0.0}
    ]
    assert [d["date"] for d in other["days"]] == ["2026-11-05"] and not other[
        "next_cursor"
    ]
    assert [d["date"] for d in view(tmp_path, limit=2)["days"]] == [
        "2026-11-05",
        "2026-11-25",
    ]
    none = view(tmp_path, start="2026-11-10", end="2026-11-15")
    assert not none["rows"] and none["status"] == "not_observed"
    assert (
        view(
            tmp_path,
            asof="2026-11-25",
            now=datetime.fromisoformat("2026-11-25T14:00:00+08:00"),
        )["rows"]
        == []
    )
    d = json.loads(h.read_bytes())
    d["observed_at_utc"] = "2026-11-25T09:01:00Z"
    h.write_text(json.dumps(d))
    assert view(tmp_path, cursor=first["next_cursor"])["status"] == "source_changed"
    original = p.read_bytes()
    p.write_bytes(original[:-1] + bytes([original[-1] ^ 1]))
    assert view(tmp_path)["status"] == "unavailable"


@pytest.mark.parametrize(
    "lines,why",
    [
        ([_line(), _line(), _line(right="賣權")], "重複"),
        ([_line()], "缺買權或賣權"),
        ([_line(oi="-"), _line(right="賣權")], "缺少雙邊"),
        ([_line(expiry=""), _line(right="賣權", expiry="")], "到期"),
        ([_line(expiry="20261216"), _line(right="賣權", expiry="20261217")], "衝突"),
        ([_line(session=""), _line(right="賣權", session="")], "盤別"),
    ],
)
def test_no_guessed_expiry_strike_oi_or_session(tmp_path, lines, why):
    _fixture(tmp_path, lines)
    got = view(tmp_path)
    day = got["days"][0]
    g = day["expiries"][0]
    assert g["max_pain"]["status"] == "unavailable" and why in g["max_pain"]["reason"]
    assert all(x["payout_points_contracts"] is None for x in g["oi_by_strike"])


def test_expiry_today_suppresses_greeks_but_retains_observed_oi_zero_and_mixed_liquidity(
    tmp_path,
):
    _fixture(
        tmp_path,
        [_line(expiry="20261125", oi="0"), _line(right="賣權", expiry="20261125")],
    )
    got = view(tmp_path)
    assert all(r["delta"] is None and "到期日" in r["reason"] for r in got["rows"])
    assert got["days"][0]["expiries"][0]["max_pain"]["status"] == "verified"
    assert got["days"][0]["expiries"][0]["oi_by_strike"][0]["call_oi"] == 0
    assert got["coverage"]["modelled_rows"] == 0


def test_restrictions_redirects_future_bounds_and_strict_strike_and_source_clocks(
    tmp_path,
):
    assert view(tmp_path / "not-a-repo", owner=False)["status"] == "restricted"
    for kw in (
        {"end": "2026-11-27"},
        {"start": "2026-11-25", "end": "2025-11-25"},
        {"limit": True},
    ):
        with pytest.raises(ValueError):
            view(tmp_path, **kw)
    path, _ = _fixture(
        tmp_path, [_line(), _line(right="賣權")], captured="2026-11-25T01:00:00Z"
    )
    assert view(tmp_path)["status"] == "unavailable"
    real = path.with_name("raw.csv")
    path.rename(real)
    path.symlink_to(real)
    assert view(tmp_path)["status"] == "unavailable"


def test_supplemental_expiry_is_not_backdated_and_damaged_optional_calendar_does_not_erase_native_expiry(
    tmp_path, monkeypatch
):
    received = datetime.fromisoformat("2026-11-26T08:30:00+08:00")
    _fixture(tmp_path, [_line(expiry=""), _line(right="賣權", expiry="")])
    monkeypatch.setattr(
        opt,
        "_calendar",
        lambda *_: ({"202612": "2026-12-16"}, "confirmed", None, received),
    )
    got = view(tmp_path)
    g = got["days"][0]["expiries"][0]
    assert (
        g["expiry_basis"] == "官方最終結算日（回溯）"
        and g["observed_at"] == received.isoformat()
    )
    assert (
        got["observed_at"] == received.isoformat()
        and got["days"][0]["raw_observed_at"] < received.isoformat()
    )
    _fixture(tmp_path, [_line(), _line(right="賣權")])

    def broken(*_):
        raise ValueError("optional calendar unverified")

    monkeypatch.setattr(opt, "_calendar", broken)
    got = view(tmp_path)
    assert (
        got["status"] == "verified"
        and got["coverage"]["historical_expiry_supplement"] == "unavailable"
    )
