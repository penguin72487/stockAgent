"""Read one externally pinned venue-only minute-panel recipe. No discovery, current head or cache writes."""
from __future__ import annotations

import json
from pathlib import Path
from time import perf_counter

from downloader import ohlcv_hot_tail as ohlcv
from stockagent.config import load_config
from stockagent.data import panel
from tools import stockagent_cold_history as cold
from tools import stockagent_cold_stream as stream
from tools import stockagent_typed_projection as typed

CONTRACT = 'stockagent.cold.minute-panel.v1'
_ROOT = Path(stream.__file__).resolve().parents[1]
_PANEL = '1289db5f886a26bc9eeb487dbe866126d47cb9f0461fbde26f3b30023386d679'
_CORE = ('date', 'open', 'max', 'min', 'close', 'Trading_Volume')
_COLUMNS = frozenset((*_CORE, 'adjclose', 'execution_price', 'execution_volume_equivalent',
                      'execution_available', 'policy_tradable', 'return_quarantined', 'lifecycle_reset',
                      'Dividends', 'Stock Splits', 'bybit_perpetual_contract_version',
                      *panel.ANNOUNCEMENT_COLUMNS, *panel.DAY_TRADE_ELIGIBILITY_COLUMNS))
_LOADED = (cold.digest(Path(panel.__file__).read_bytes()), cold.digest(Path(ohlcv.__file__).read_bytes()))


def _recipe(market):
    cold.need(market in ('okx', 'binance'))
    directory = _ROOT/'configs'/'markets'
    config = directory/(market+'_1m_venue_only_v1.yaml')
    base = directory/'crypto.yaml'
    before = (cold.digest(config.read_bytes()), cold.digest(base.read_bytes()))
    options = load_config(config)
    d = options.data
    cold.need(before == (cold.digest(config.read_bytes()), cold.digest(base.read_bytes()))
              and _LOADED == (cold.digest(Path(panel.__file__).read_bytes()), cold.digest(Path(ohlcv.__file__).read_bytes()))
              and d.crypto_exchange_scope == market and d.crypto_information_scope == 'venue_only'
              and str(d.parquet_root) == 'data_'+market+'/1m' and options.trading.frequency == '1m'
              and d.tradable_mode == 'tradable' and d.trading_volume_policy == 'auto' and not d.feature_exclude
              and not d.feature_zero_fill and not d.feature_availability_indicators and not d.feature_shift_next_session
              and not d.use_external_features and not d.external_feature_path and not d.use_tw_public_rules
              and not d.usd_only_trading_pairs and d.panel_start_date is None
              and d.feature_include and set(d.feature_include) <= set(panel.BASE_PANEL_FEATURE_COLUMNS)
              and panel.DAY_TRADE_OPEN_GAP_FEATURE not in d.feature_include)
    return dict(contract=CONTRACT, market=market, config_sha256=before[0], base_sha256=before[1],
                panel_sha256=_LOADED[0], ohlcv_sha256=_LOADED[1], benchmark_name=d.benchmark_name,
                feature_include=list(d.feature_include), tradable_mode=d.tradable_mode,
                trading_volume_policy=d.trading_volume_policy, external_features=False)


def recipe(market, members):
    """Ordered source lists contain one pinned base, optionally followed by its pinned hot tail."""
    return cold.canonical(dict(_recipe(market), members=members))


def _verified_evidence(record, digest, proof_files):
    if digest is None:
        return None
    cold.need(type(digest) is str and cold._HASH.fullmatch(digest) and digest in proof_files)
    receipt, encoded = proof_files[digest]
    verified = typed.TypedProof.from_receipt(receipt, digest, encoded)
    cold.need(verified.source == cold.history._digest(record))
    return verified


def _generation(refs, market, item, hot, proofs):
    cold.need(type(item) is dict and set(item) == {'record', 'receipt_sha256'})
    record = item['record']
    cold.need(type(record) is dict and set(record) == {'pin', 'lineage_sha256', 'references', 'primary_generation',
                                                       'dictionary_sha256', 'retained_references'})
    pin = cold.ColdPin.from_record(record['pin'])
    cold.need(pin.market == market and record['references'] == refs.pin
              and all(type(record[k]) is str and cold._HASH.fullmatch(record[k])
                      for k in ('lineage_sha256', 'primary_generation', 'dictionary_sha256')))
    proof = _verified_evidence(record, item['receipt_sha256'], proofs)
    snap = refs.open_version(pin, projection=proof)
    area = Path(snap._row['folder']).parents[2].as_posix()
    held = refs.retained_pin if any(link[4] for link in snap._links) else None
    cold.need(area == ('1m/_hot_tail' if hot else '1m') and snap.pin == pin
              and held == record['retained_references'] and record['primary_generation'] == snap._row['primary_generation']
              and record['lineage_sha256'] == cold.history._digest(snap.identity)
              and set(_CORE) <= set(snap.schema.names))
    return snap


class PanelReader:
    """One caller owns the References object. Both inputs and output order are part of the recipe."""

    def __init__(self, references, encoded, expected_sha256, *, evidence=None):
        cold.need(type(references) is stream.References and type(encoded) is bytes and 0 < len(encoded) <= 16 << 20
                  and cold.digest(encoded) == expected_sha256)
        doc = json.loads(encoded, object_pairs_hook=cold.history._unique)
        cold.need(type(doc) is dict and cold.canonical(doc) == encoded and type(doc.get('members')) is list
                  and doc['members'] and recipe(doc['market'], doc['members']) == encoded)
        self._pin = expected_sha256
        self._doc = doc
        self._inputs = {}
        self.audit = []
        for parts in doc['members']:
            cold.need(type(parts) is list and 1 <= len(parts) <= 2)
            snaps = tuple(_generation(references, doc['market'], item, j == 1, evidence or {})
                          for j, item in enumerate(parts))
            name = snaps[0].identity['logical_name']
            cold.need(cold.history._NAME.fullmatch(name) and all(s.identity['logical_name'] == name for s in snaps))
            path = Path('data_'+doc['market'])/'1m'/name
            cold.need(path not in self._inputs)
            self._inputs[path] = (snaps, tuple(cold.canonical(item['record']) for item in parts))
        symbols = [panel._symbol_name_from_path(path) for path in self._inputs]
        cold.need(len(set(symbols)) == len(symbols) and doc['benchmark_name'] in symbols)

    def _check(self):
        cold.need(cold.digest(cold.canonical(self._doc)) == self._pin
                  and _recipe(self._doc['market']) == {k:v for k,v in self._doc.items() if k != 'members'}
                  and len(self._inputs) == len(self._doc['members']))
        for (path, (snaps, records)), members in zip(self._inputs.items(), self._doc['members'], strict=True):
            cold.need(records == tuple(cold.canonical(m['record']) for m in members)
                      and len(snaps) == len(records)
                      and path == Path('data_'+self._doc['market'])/'1m'/snaps[0].identity['logical_name'])

    def _read(self, path, *, tail_rows=None):
        cold.need(path in self._inputs and (tail_rows is None or type(tail_rows) is int and tail_rows > 0))
        snaps, records = self._inputs[path]
        names = dict.fromkeys(name for snap in snaps for name in snap.schema.names)
        # Derive only consumed columns for the reviewed converter. New converter versions read all columns.
        columns = [n for n in names if n in _COLUMNS] if self._doc['panel_sha256'] == _PANEL else None
        start = perf_counter()
        table = ohlcv.read_logical_parquet(path, columns=columns, pinned_parts=snaps, tail_rows=tail_rows).to_arrow()
        for snap, record in zip(snaps, records, strict=True):
            cold.need(cold.canonical(snap.snapshot_record()) == record)
            self.audit.append(dict(snap.audit, projected_columns=table.num_columns,
                                   load_seconds=perf_counter()-start if snap is snaps[-1] else 0.0))
        cold.need(table.num_rows > 0)
        return table

    def raw_tail_reader(self, path, *, tail_rows):
        """Callback for the canonical _load_symbol_arrays_pyarrow_tail interface."""
        self._check()
        return self._read(Path(path), tail_rows=tail_rows)

    def read_panel(self, *, with_sources=False):
        """Run the native Arrow conversion and dense panel builder on the complete pinned source list."""
        self._check()
        self.audit = []
        symbols = []
        for path in self._inputs:
            arrays = panel._symbol_arrays_from_arrow_table(
                self._read(path), path, tradable_mode=self._doc['tradable_mode'],
                trading_volume_policy=self._doc['trading_volume_policy'], raw_input_features=False)
            cold.need(arrays.dates.size > 0)
            symbols.append(arrays)
        result = panel._build_panel_from_symbol_arrays(
            symbols, benchmark_name=self._doc['benchmark_name'], feature_include=tuple(self._doc['feature_include']))
        self._check()
        cold.need(len(result.symbols) == len(symbols) and result.feature_names == self._doc['feature_include'])
        return (result, symbols) if with_sources else result
