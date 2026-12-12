from __future__ import annotations

from datetime import date
from io import BytesIO
from http.client import RemoteDisconnected
import json
from pathlib import Path
from types import SimpleNamespace
from urllib.error import HTTPError

import polars as pl
import pytest

from downloader import download_crypto_etf_history as etf
from downloader import download_dune_crypto_history as dune
from downloader import download_free_public_context as public
from downloader.common import provider_rate_limit


ROOT = Path(__file__).resolve().parents[1]


def test_indexed_usdc_uses_directional_fallback_and_finishes_full_pages(monkeypatch):
    from scripts import recover_usdc_issuance_history as recovery

    monkeypatch.setattr(recovery, 'INDEX_PAGE_ROWS', 2)
    address = '0x' + 'f' * 64
    topic = recovery.TRANSFER
    zero = recovery.ZERO

    def event(index, topics):
        return dict(address=recovery.USDC, topics=topics, blockNumber='0x5', logIndex=hex(index),
                    blockHash='0x' + '1' * 64, transactionHash='0x' + '2' * 64, data='0x' + '0' * 63 + 'f')

    mint = [event(0, [topic, zero, address]), event(1, [topic, zero, address])]
    burn = [event(2, [topic, address, zero])]
    foreign = event(3, ['0x' + '3' * 64, address, zero])
    replies = iter([[*burn, foreign], mint, [], burn])
    queries = []

    def fetch(**params):
        queries.append(params)
        return next(replies), Path(str(len(queries)))

    index = object.__new__(recovery.Explorer)
    index.fetch = fetch
    events, evidence = index.events(5, 6)
    assert [entry[2] for entry in events.values()] == ['mint', 'mint', 'burn']
    assert [query['page'] for query in queries] == [1, 1, 2, 1]
    assert all(query['topic0'] == topic and query['toBlock'] == 5 for query in queries)
    assert len(evidence) == 4


def test_retired_etf_filer_uses_official_cik_without_reassigning_reused_ticker(tmp_path):
    from downloader import download_crypto_etf_history as etf

    historical = {"cik": 1868282, "name": "Osprey Solana Trust",
                  "filing_index_url": "https://www.sec.gov/Archives/edgar/data/1868282/000149315226041230/0001493152-26-041230-index.htm"}
    fund = {"ticker": "OSOL", "asset": "SOL", "issuer": "Osprey", "historical_sec_filer": historical}

    class Client:
        def get(self, url, **kwargs):
            if url.endswith("company_tickers.json"):
                return b'{"0":{"ticker":"OSOL","cik_str":123,"title":"New ticker owner"}}', None
            return b'{"cik":"0001868282","name":"Different filing entity"}', None

    config = {"company_tickers_url": "https://www.sec.gov/files/company_tickers.json",
              "submissions_url_template": "https://data.sec.gov/submissions/CIK{cik10}.json"}
    entities, missing, requests = etf._resolve_sec_entities(Client(), tmp_path, config, [fund], "tester")
    assert not missing and requests == 1
    assert entities[0]["cik"] == historical["cik"]
    assert entities[0]["historical_sec_filer"] == historical
    with pytest.raises(ValueError, match="does not match the official submissions response"):
        etf._sec_entity(Client(), tmp_path, config, **entities[0], user_agent="tester",
                        download_documents=False, max_documents=0)
    assert not (tmp_path / "normalized").exists()


def test_dune_contracts_are_versioned_and_bound_to_three_active_cex_labels() -> None:
    contracts = dune._load_contracts(
        ROOT / "configs/dune_crypto_queries.json",
        selected=None,
    )

    assert {item.fact_family for item in contracts} == {
        "dex_asset_activity",
        "cex_labeled_token_flows",
        "stablecoin_mint_burn",
    }
    assert len({item.query_id for item in contracts}) == len(contracts)
    for contract in contracts:
        assert "{{start_date}}" in contract.sql
        assert "{{end_date}}" in contract.sql
        assert len(contract.sql_sha256) == 64
        assert set(contract.primary_key) <= set(contract.expected_columns)
        assert contract.performance == "small"
    cex = next(item for item in contracts if item.fact_family == "cex_labeled_token_flows")
    lowered = cex.sql.lower()
    assert all(name in lowered for name in ("binance", "okx", "bybit"))
    assert all(name not in lowered for name in ("coinbase", "kraken", "bitfinex", "hyperliquid"))


def test_dune_old_window_keeps_its_observed_end_and_does_not_reuse_unbound_query(tmp_path):
    contract = dune._load_contracts(ROOT / "configs/dune_crypto_queries.json", selected=None)[0]
    partition = dune.Partition(contract, date(2026, 1, 1), date(2026, 4, 1))
    binding = dict(query_id=contract.query_id, sql_sha256=contract.sql_sha256,
                   contract_id=contract.query_id, dune_query_id=contract.dune_query_id,
                   partition_id=partition.partition_id, window_start=partition.start.isoformat(),
                   window_end_exclusive="2026-03-30")
    done = dune._parquet_path(tmp_path, partition)
    done.parent.mkdir(parents=True)
    pl.DataFrame({"_dune_contract_id": [contract.query_id]}).write_parquet(done)
    dune._atomic_json(dune._receipt_path(tmp_path, partition), {
        **binding, "status": "complete", "completed_at_utc": "2026-03-31T00:00:00+00:00",
    })
    assert dune._partition_due(tmp_path, partition, force=False, today=date(2026, 11, 24))
    dune._atomic_json(dune._execution_state_path(tmp_path, partition), {
        **binding, "status": "submitted", "execution_id": "older-window",
    })
    with pytest.raises(dune.DuneExecutionUnconfirmed, match="exact window"):
        dune._run_partition(None, tmp_path, partition)


def test_dune_partition_validation_rejects_duplicate_and_out_of_window_rows() -> None:
    contract = dune.QueryContract(
        query_id="fixture_v1",
        dune_query_id=0,
        sql_path=Path("fixture.sql"),
        sql="SELECT '{{start_date}}', '{{end_date}}'",
        sql_sha256="a" * 64,
        fact_family="fixture",
        primary_key=("event_date", "asset"),
        event_time_column="event_date",
        expected_columns=("event_date", "asset", "value"),
        history_start=date(2026, 1, 1),
        chunk_months=1,
        cadence_seconds=86400,
        performance="medium",
    )
    partition = dune.Partition(contract, date(2026, 1, 1), date(2026, 2, 1))
    assert partition.partition_id == "2026-01-01"
    good = pl.DataFrame(
        {"event_date": ["2026-01-02"], "asset": ["BTC"], "value": [1.0]}
    )
    assert dune._validate_frame(good, partition).height == 1

    duplicate = pl.concat([good, good])
    with pytest.raises(RuntimeError, match="duplicate"):
        dune._validate_frame(duplicate, partition)
    outside = good.with_columns(pl.lit("2026-02-01").alias("event_date"))
    with pytest.raises(RuntimeError, match="escape partition"):
        dune._validate_frame(outside, partition)


def test_dune_lineage_upgrade_is_local_and_credit_free(tmp_path: Path) -> None:
    contract = dune.QueryContract(
        query_id="fixture_v1",
        dune_query_id=0,
        sql_path=Path("fixture.sql"),
        sql="SELECT '{{start_date}}', '{{end_date}}'",
        sql_sha256="a" * 64,
        fact_family="fixture",
        primary_key=("event_date",),
        event_time_column="event_date",
        expected_columns=("event_date",),
        history_start=date(2026, 1, 1),
        chunk_months=1,
        cadence_seconds=86400,
        performance="medium",
    )
    partition = dune.Partition(contract, date(2026, 1, 1), date(2026, 2, 1))
    parquet_path = dune._parquet_path(tmp_path, partition)
    receipt_path = dune._receipt_path(tmp_path, partition)
    dune._atomic_parquet(
        parquet_path,
        pl.DataFrame(
            {
                "event_date": ["2026-01-01"],
                "_dune_query_id": ["fixture_v1"],
            }
        ),
    )
    dune._atomic_json(
        receipt_path,
        {
            "status": "complete",
            "sql_sha256": contract.sql_sha256,
            "completed_at_utc": "2026-02-01T00:00:00+00:00",
        },
    )

    dune._upgrade_partition_lineage(tmp_path, partition)

    upgraded = pl.read_parquet(parquet_path)
    assert upgraded["_dune_contract_id"].item() == "fixture_v1"
    assert upgraded["_dune_query_id"].item() == 0
    receipt = json.loads(receipt_path.read_text(encoding="utf-8"))
    assert receipt["contract_id"] == "fixture_v1"
    assert receipt["dune_query_id"] == 0


def test_progress_can_publish_external_block_without_fabricating_completion(
    tmp_path: Path,
) -> None:
    progress = dune.PersistentProgress(
        tmp_path / "progress.json",
        label="Dune fixture",
        total=10,
        unit="partitions",
        basis="fixture",
    )
    progress.update("fixture", "blocked_credits")
    progress.finish(state="blocked")

    payload = json.loads((tmp_path / "progress.json").read_text(encoding="utf-8"))
    assert payload["state"] == "blocked"
    assert payload["current"] == 1
    assert payload["ratio"] == 0.1


def test_dune_subscription_tier_error_is_a_non_retryable_global_gate(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    error = HTTPError(
        "https://api.dune.com/api/v1/sql/execute",
        400,
        "Bad Request",
        {},
        BytesIO(
            b'{"error":"This performance tier is not available with your '
            b'subscription. Please upgrade your subscription plan"}'
        ),
    )
    calls = 0

    def fail_once(*_args, **_kwargs):
        nonlocal calls
        calls += 1
        raise error

    monkeypatch.setattr(dune, "urlopen", fail_once)
    client = dune.DuneClient(
        "not-a-real-key",
        max_retries=5,
        retry_base=0.1,
        poll_seconds=1,
        page_size=100,
    )

    with pytest.raises(dune.DuneSubscriptionBlocked, match="subscription"):
        client.execute("select 1", "small")
    assert calls == 1


@pytest.mark.parametrize('status', [401, 403])
def test_dune_denied_sql_access_is_a_gate_before_partition_fanout(tmp_path, monkeypatch, status):
    calls = []

    def reject(request, **_):
        calls.append(request.full_url)
        raise HTTPError(request.full_url, status, "denied", {}, BytesIO(b'private upstream body'))

    monkeypatch.setattr(dune, "urlopen", reject)
    monkeypatch.setattr(dune.SharedRateLimiter, "wait", lambda *args: None)
    monkeypatch.setenv("DUNE_API_KEY", "fixture")
    monkeypatch.setattr(dune, "parse_args", lambda: SimpleNamespace(
        config=ROOT / "configs/dune_crypto_queries.json", output_dir=tmp_path, env_file=tmp_path / ".env",
        queries=None, start_date=None, end_date="2026-12-05", force=False, max_partitions=3,
        workers=3, max_retries=5, retry_base=0.1, poll_seconds=1, page_size=100,
    ))
    assert dune.main() == 0
    summary = json.loads((tmp_path / "download_summary.json").read_bytes())
    assert summary["state"] == "blocked" and summary["blocked_subscription_partitions"] == 3
    refusal = next(row for row in summary["results"] if row["status"] == "blocked_subscription")
    assert f"HTTP {status}" in refusal["message"] and "private upstream body" not in refusal["message"]
    assert len(calls) == 1
    assert dune.main() == 0
    assert len(calls) == 1


def test_crypto_etf_retries_remote_disconnect_without_dropping_source(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    calls = 0

    class Response:
        headers = {"content-type": "application/json"}

        def __enter__(self):
            return self

        def __exit__(self, *_args):
            return None

        def read(self):
            return b'{}'

    def flaky_urlopen(*_args, **_kwargs):
        nonlocal calls
        calls += 1
        if calls == 1:
            raise RemoteDisconnected("remote closed")
        return Response()

    class Limiter:
        def wait(self):
            return None

        def defer(self, _seconds):
            return None

    monkeypatch.setattr(etf, "urlopen", flaky_urlopen)
    client = etf.HttpClient(max_retries=1, retry_base=0.1)
    monkeypatch.setattr(client, "_limiter", lambda _profile: Limiter())
    body, headers = client.get(
        "https://www.sec.gov/test", profile_name="sec_edgar", user_agent="unit-test"
    )
    assert body == b'{}'
    assert headers == {"content-type": "application/json"}
    assert calls == 2


def test_generic_public_context_cannot_reenable_non_selected_exchanges() -> None:
    deferred = public.DEFERRED_EXCHANGE_DATASETS

    assert {
        "hyperliquid_perp_context",
        "deribit_btc_options",
        "coinbase_exchange_products",
        "kraken_asset_pairs",
        "bitfinex_all_tickers",
    } <= deferred
    active = {spec.dataset for spec in public.DATASETS if spec.dataset not in deferred}
    assert not active & deferred


def test_crypto_etf_registry_has_unique_sec_and_issuer_identity() -> None:
    registry = json.loads(
        (ROOT / "configs/crypto_etf_sources.json").read_text(encoding="utf-8")
    )
    funds = registry["sec"]["funds"]
    issuer_sources = registry["issuer_sources"]

    assert len(funds) >= 30
    assert len({item["ticker"] for item in funds}) == len(funds)
    assert len({item["id"] for item in issuer_sources}) == len(issuer_sources)
    assert {item["ticker"] for item in issuer_sources} == {"IBIT", "ETHA", "BITB"}
    assert provider_rate_limit("sec_edgar").requests_per_second == 10.0


def test_sec_user_agent_preserves_contact_and_normalizes_non_ascii_identity() -> None:
    assert etf._sec_user_agent(
        "研究者 中文組織 researcher@example.org"
    ) == "stockAgent research researcher@example.org"
    assert etf._sec_user_agent(
        "Alice Example Fund alice@example.org"
    ) == "Alice Example Fund alice@example.org"
    assert etf._sec_user_agent("研究者 中文組織", "fallback@example.org") == (
        "stockAgent research fallback@example.org"
    )
    assert etf._sec_user_agent("missing contact") == ""


def test_sec_primary_document_uses_official_complete_submission_fallback(
    tmp_path: Path,
) -> None:
    class FakeClient:
        def get(
            self,
            url: str,
            *,
            profile_name: str,
            user_agent: str,
            accept: str = "",
        ) -> tuple[bytes, dict[str, str]]:
            del profile_name, user_agent, accept
            if url.endswith("submissions.json"):
                return (
                    json.dumps(
                        {
                            "name": "Fixture Trust",
                            "filings": {
                                "recent": {
                                    "accessionNumber": ["0000000001-26-000001"],
                                    "form": ["10-K"],
                                    "primaryDocument": ["broken.htm"],
                                },
                                "files": [],
                            },
                        }
                    ).encode(),
                    {},
                )
            if url.endswith("companyfacts.json"):
                return b'{"facts": {}}', {}
            if url.endswith("broken.htm"):
                raise etf.HttpStatusError(503, url, "fixture unavailable")
            if url.endswith("0000000001-26-000001.txt"):
                return b"<SEC-DOCUMENT>complete fixture</SEC-DOCUMENT>", {}
            raise AssertionError(url)

    result = etf._sec_entity(
        FakeClient(),  # type: ignore[arg-type]
        tmp_path,
        {
            "submissions_url_template": "https://example.test/{cik10}/submissions.json",
            "submission_shard_url_template": "https://example.test/{name}",
            "companyfacts_url_template": "https://example.test/{cik10}/companyfacts.json",
            "primary_document_url_template": (
                "https://example.test/{cik}/{accession_compact}/{primary_document}"
            ),
            "complete_submission_url_template": (
                "https://example.test/{cik}/{accession_compact}/"
                "{accession}.txt"
            ),
            "forms": ["10-K"],
        },
        cik=1,
        tickers=["TEST"],
        assets=["BTC"],
        issuers=["Fixture"],
        title="Fixture Trust",
        user_agent="stockAgent test test@example.org",
        download_documents=True,
        max_documents=0,
    )

    assert result.status == "complete"
    manifest = json.loads(
        (tmp_path / "normalized/sec/0000000001/manifest.json").read_text()
    )
    receipt = manifest["primary_documents"][0]
    assert receipt["status"] == "fallback_complete_submission"
    assert Path(receipt["raw_path"]).is_file()
    assert manifest["document_failures"] == []

    cached_result = etf._sec_entity(
        FakeClient(),  # type: ignore[arg-type]
        tmp_path,
        {
            "submissions_url_template": "https://example.test/{cik10}/submissions.json",
            "submission_shard_url_template": "https://example.test/{name}",
            "companyfacts_url_template": "https://example.test/{cik10}/companyfacts.json",
            "primary_document_url_template": (
                "https://example.test/{cik}/{accession_compact}/{primary_document}"
            ),
            "complete_submission_url_template": (
                "https://example.test/{cik}/{accession_compact}/{accession}.txt"
            ),
            "forms": ["10-K"],
        },
        cik=1,
        tickers=["TEST"],
        assets=["BTC"],
        issuers=["Fixture"],
        title="Fixture Trust",
        user_agent="stockAgent test test@example.org",
        download_documents=True,
        max_documents=0,
    )
    assert cached_result.status == "complete"
    cached_manifest = json.loads(
        (tmp_path / "normalized/sec/0000000001/manifest.json").read_text()
    )
    assert cached_manifest["primary_documents"][0]["status"] == (
        "cached_complete_submission"
    )


def test_sec_submission_and_companyfacts_normalization_keeps_availability() -> None:
    filings = etf._filing_rows(
        {
            "filings": {
                "recent": {
                    "accessionNumber": ["0001-26-000001"],
                    "form": ["10-K"],
                    "primaryDocument": ["annual.htm"],
                }
            }
        }
    )
    assert filings == [
        {
            "accessionNumber": "0001-26-000001",
            "form": "10-K",
            "primaryDocument": "annual.htm",
        }
    ]

    rows = etf._companyfact_rows(
        {
            "facts": {
                "us-gaap": {
                    "Assets": {
                        "label": "Assets",
                        "description": "Total assets",
                        "units": {
                            "USD": [
                                {
                                    "val": 100,
                                    "end": "2025-12-31",
                                    "filed": "2026-02-01",
                                    "form": "10-K",
                                    "accn": "0001-26-000001",
                                }
                            ]
                        },
                    }
                }
            }
        },
        cik="0000000001",
        tickers=["TEST"],
        title="Test Trust",
        retrieved_at="2026-08-17T00:00:00+00:00",
    )
    assert rows[0]["value_float"] == 100.0
    assert rows[0]["available_at_utc"] == "2026-02-01T23:59:59+00:00"


def test_ishares_holdings_and_bitwise_page_adapters_are_source_timestamped() -> None:
    ishares_raw = (
        "iShares Bitcoin Trust ETF\n"
        "Fund Holdings as of,\"Aug 13, 2026\"\n"
        "Shares Outstanding,\"1,000.00\"\n\n"
        "Ticker,Name,Sector,Asset Class,Market Value,Weight (%),Notional Value,Quantity,Market Currency,Accrual Date\n"
        '"BTC","BITCOIN","-","Alternative","100.00","100.00","100.00","1.00000","BTC","-"\n'
    ).encode()
    spec = {
        "id": "ishares_fixture",
        "provider": "iShares",
        "ticker": "IBIT",
        "asset": "BTC",
    }
    parsed = etf._parse_ishares_holdings(
        spec,
        ishares_raw,
        "2026-08-17T00:00:00+00:00",
        "a" * 64,
    )
    assert parsed.holdings[0]["as_of_date"] == "2026-08-13"
    assert parsed.daily_metrics[0]["value"] == 1000.0
    assert parsed.holdings[0]["available_at_utc"] == "2026-08-17T00:00:00+00:00"

    next_data = {
        "props": {
            "pageProps": {
                "fundData": {
                    "data": {
                        "navAndMarketPrice": {
                            "chart": {
                                "nav": [[1704920400000, 25.0]],
                                "marketPrice": [[1704920400000, 25.1]],
                            }
                        },
                        "fundDetails": {"asOfDate": "2026-08-14", "netAssets": 10},
                        "holdings": {"asOfDate": "2026-08-14", "basket": []},
                    }
                },
                "proofOfReservesSnapshotData": {
                    "timestamp": "2026-08-15T01:00:00Z",
                    "totalReserve": 2,
                    "totalNAV": 1.9,
                    "ripcord": False,
                },
            }
        }
    }
    html = (
        '<html><script id="__NEXT_DATA__" type="application/json">'
        + json.dumps(next_data)
        + "</script></html>"
    ).encode()
    bitwise = etf._parse_bitwise(
        {"id": "bitwise_fixture", "provider": "Bitwise", "ticker": "BITB", "asset": "BTC"},
        html,
        "2026-08-17T00:00:00+00:00",
        "b" * 64,
    )
    assert {row["metric"] for row in bitwise.daily_metrics} >= {
        "nav_per_share",
        "market_price_per_share",
        "net_assets",
    }
    assert bitwise.reserves[0]["ripcord"] is False
    assert "not independently" in bitwise.reserves[0]["definition"]


@pytest.mark.parametrize("show_reserves", [False, True])
def test_bitwise_current_public_page_preserves_dates_and_accounting_units(show_reserves):
    fund = {"ticker": "BITB", "details": {"asOfDate": "2026-08-14", "netAssets": 100},
            "navMarketPrice": {"chart": {"nav": [{"t": 1704844800000, "v": 25.0}]}},
            "holdings": "$b:props:holdings"}
    holdings = {"asOfDate": "2026-08-15", "basket": [{"ticker": "BTC", "name": "Bitcoin",
                 "assetInTrust": 1.25, "weight": 1.0}]}
    stream = "a:" + json.dumps({"fund": {"aggregate": fund}}) + "\nb:" + json.dumps(holdings) + "\n"
    html = "".join("<script>self.__next_f.push(" + json.dumps([1, part]) + ")</script>"
                   for part in (stream[:17], stream[17:])).encode()
    if show_reserves:
        html += b"""<section><h2>Proof of Reserves Transparency</h2>
        <div>Data as of: 08/14/2026</div><div><span>Trust Net Assets</span><span>34,347 BTC</span></div>
        <div><span>Bitcoin Reserve</span><span>34,348 BTC</span></div></section>
        <section><h2>Holdings</h2><div>Data as of: 08/15/2026</div></section>"""

    captured_at = "2026-08-17T00:00:00+00:00"
    result = etf._parse_bitwise(
        {"id": "bitwise_fixture", "provider": "Bitwise", "ticker": "BITB", "asset": "BTC"},
        html, captured_at, "b" * 64,
    )

    if show_reserves:
        assert result.result.status == "complete"
        assert len(result.reserves) == 1
        reserve = result.reserves[0]
        assert reserve["snapshot_date"] == "2026-08-14"
        assert reserve["snapshot_at_utc"] is None and reserve["ripcord"] is None
        assert reserve["available_at_utc"] == captured_at
        assert (reserve["reserve_asset_units"], reserve["nav_asset_units"]) == (34348.0, 34347.0)
    else:
        assert result.result.status == "degraded" and not result.reserves
    assert result.daily_metrics[0]["event_date"] == "2024-01-10"
    assert result.daily_metrics[0]["available_at_utc"] == captured_at
    assert result.holdings[0]["as_of_date"] == "2026-08-15"
    assert result.holdings[0]["quantity"] == 1.25 and result.holdings[0]["currency"] == "BTC"


@pytest.mark.parametrize("other_fund", [False, True])
def test_bitwise_component_chart_requires_one_identified_fund(other_fund):
    observed = "2026-12-01T00:00:00+00:00"
    fund = {"ticker": "BITB", "factSheetUrl": "https://fixture/bitb.pdf", "sections": []}
    components = [fund, {"navSeries": [[1704844800000, 25]], "marketPriceSeries": [[1704844800000, 25.5]]},
                  {"holdings": {"asOfDate": "2026-11-30", "basket": [{"ticker": "BTC", "weight": 1,
                                                                         "assetInTrust": 1.25}]}}]
    if other_fund:
        components.append({**fund, "ticker": "ETHW"})
    records = "".join(f"{i:x}:{json.dumps(component)}\n" for i, component in enumerate(components))
    html = ("<script>self.__next_f.push(" + json.dumps([1, records]) + ")</script>").encode()
    spec = {"id": "bitwise_fixture", "provider": "Bitwise", "ticker": "BITB", "asset": "BTC"}
    if other_fund:
        with pytest.raises(ValueError, match="unique"):
            etf._parse_bitwise(spec, html, observed, "b" * 64)
        return
    frame = etf._parse_bitwise(spec, html, observed, "b" * 64)
    assert [(r["metric"], r["value"]) for r in frame.daily_metrics] == [
        ("nav_per_share", 25), ("market_price_per_share", 25.5)]
    assert {r["available_at_utc"] for r in frame.daily_metrics} == {observed}
    assert [(r["as_of_date"], r["quantity"], r["weight_percent"]) for r in frame.holdings] == [
        ("2026-11-30", 1.25, 100)]
    assert frame.result.status == "degraded" and not frame.reserves


def test_no_new_issuer_rows_still_reports_the_retained_inventory(tmp_path):
    path = tmp_path / "issuer_reserves.parquet"
    rows = [{"snapshot_at_utc": "2026-08-17T00:00:00+00:00",
             "observed_at_utc": "2026-08-17T01:00:00+00:00"}]

    assert etf._upsert_rows(path, rows, ["snapshot_at_utc"]) == 1
    assert etf._upsert_rows(path, [], ["snapshot_at_utc"]) == 1


def test_reserve_upsert_preserves_existing_timestamps_and_distinct_dated_disclosures(tmp_path):
    path = tmp_path / "issuer_reserves.parquet"
    original = {"source_id": "bitwise", "ticker": "BITB", "snapshot_at_utc": "2026-08-17T00:00:00+00:00",
                "observed_at_utc": "2026-08-17T01:00:00+00:00"}
    etf._upsert_rows(path, [original], ["source_id", "ticker", "snapshot_at_utc"])
    dates = [{**original, "snapshot_at_utc": None, "snapshot_date": day} for day in ("2026-08-18", "2026-08-19")]
    keys = ["source_id", "ticker", "snapshot_at_utc", "snapshot_date"]
    assert etf._upsert_rows(path, dates, keys) == 3
    assert etf._upsert_rows(path, dates, keys) == 3
    assert etf.read_frame(path).get_column("snapshot_date").drop_nulls().to_list() == ["2026-08-18", "2026-08-19"]


@pytest.mark.parametrize("date_kind", ["text", "timestamp"])
def test_ishares_xls_preserves_row_order_nulls_and_source_clock(monkeypatch, date_kind) -> None:
    dates = ["2026-01-03", "invalid", "2026-01-01"]
    if date_kind == "timestamp":
        dates = [etf.pd.Timestamp(dates[0]), etf.pd.NaT, etf.pd.Timestamp(dates[2])]
    table = etf.pd.DataFrame([
        ["header", "date", "units", "sold", "proceeds"],
        [None] * 5,
        [1, dates[0], "1.25", None, "3,000"],
        [2, dates[1], "999", "999", "999"],
        [3, dates[2], None, "4.5", "-"],
    ])
    monkeypatch.setattr(etf.pd, "ExcelFile", lambda *args, **kwargs: SimpleNamespace(sheet_names=["Gross Proceeds 2026"]))
    monkeypatch.setattr(etf.pd, "read_excel", lambda *args, **kwargs: table)
    spec = {"id": "tax_fixture", "provider": "iShares", "ticker": "IBIT", "asset": "BTC"}
    observed, digest = "2026-02-01T01:02:03+00:00", "d" * 64
    parsed = etf._parse_ishares_xls(spec, b"fixture", observed, digest)
    rows = parsed.daily_metrics
    assert [(row["event_date"], row["metric"], row["value"], row["unit"]) for row in rows] == [
        ("2026-01-03", "asset_units_per_share", 1.25, "BTC/share"),
        ("2026-01-03", "asset_units_sold_for_expenses_per_share", None, "BTC/share"),
        ("2026-01-03", "expense_sale_proceeds_per_share", 3000.0, "USD/share"),
        ("2026-01-01", "asset_units_per_share", None, "BTC/share"),
        ("2026-01-01", "asset_units_sold_for_expenses_per_share", 4.5, "BTC/share"),
        ("2026-01-01", "expense_sale_proceeds_per_share", None, "USD/share"),
    ]
    for row in rows:
        assert {key: row[key] for key in ["source_id", "provider", "ticker", "asset"]} == {
            "source_id": "tax_fixture", "provider": "iShares", "ticker": "IBIT", "asset": "BTC",
        }
        assert row["observed_at_utc"] == row["available_at_utc"] == observed
        assert row["raw_sha256"] == digest
        assert row["point_in_time_state"] == "historical_first_observed_at_retrieval"
    assert parsed.result.rows == 6 and parsed.result.status == "complete"
    assert parsed.holdings == parsed.reserves == []


def test_ishares_xls_numeric_cells_keep_common_array_coercion(monkeypatch) -> None:
    table = etf.pd.DataFrame([
        [0, 0, 0, 0.0, 0.0], [0, 0, 0, 0.0, 0.0],
        [1, -1, 2**53 + 1, 0.0, -0.0],
        [2, 86_400_000_000_000, 7, 8.0, 9.0],
    ])
    monkeypatch.setattr(etf.pd, "ExcelFile", lambda *args, **kwargs: SimpleNamespace(sheet_names=["Gross Proceeds"]))
    monkeypatch.setattr(etf.pd, "read_excel", lambda *args, **kwargs: table)
    parsed = etf._parse_ishares_xls(
        {"id": "numeric_fixture", "provider": "iShares", "ticker": "IBIT", "asset": "BTC"},
        b"fixture", "2026-02-01T00:00:00+00:00", "e" * 64,
    )
    assert [row["event_date"] for row in parsed.daily_metrics] == ["1969-12-31"] * 3 + ["1970-01-02"] * 3
    assert [row["value"] for row in parsed.daily_metrics] == [float(2**53), 0.0, -0.0, 7.0, 8.0, 9.0]
    assert str(parsed.daily_metrics[2]["value"]) == "-0.0"


@pytest.mark.parametrize("missing_sheet", [True, False])
def test_ishares_xls_rejects_missing_sheet_or_short_schema(monkeypatch, missing_sheet) -> None:
    names = ["unrelated"] if missing_sheet else ["Gross Proceeds"]
    monkeypatch.setattr(etf.pd, "ExcelFile", lambda *args, **kwargs: SimpleNamespace(sheet_names=names))
    monkeypatch.setattr(etf.pd, "read_excel", lambda *args, **kwargs: etf.pd.DataFrame([[1, 2, 3, 4]]))
    with pytest.raises(RuntimeError, match="Gross Proceeds sheet is missing" if missing_sheet else "unexpected Gross Proceeds schema"):
        etf._parse_ishares_xls(
            {"id": "invalid_fixture", "provider": "iShares", "ticker": "IBIT", "asset": "BTC"},
            b"fixture", "2026-02-01T00:00:00+00:00", "f" * 64,
        )
