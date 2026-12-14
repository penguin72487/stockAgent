"""Causal, feature-wide prefix sums for factorized research panels.

Sums exclude the boundary itself. Each stock keeps its own full feature
coordinates. No parameter-dependent state is persisted across updates.
"""
from __future__ import annotations

import hashlib
import json
import os
from pathlib import Path
import tempfile

import numpy as np
import torch

from stockagent.data.factorized_sparse_rows import FactorizedSparseRowStore
from stockagent.data.panel_cache import _cache_writer_lock
from stockagent.storage_layout import admit_output


STRIDE = 64
ABI = "causal_prefix_csr_centered_f64_v1"


class PrefixBank:
    """Store exact FP64 running sums of the FP32 normalized CSR and zero term.

    Disk checkpoints, if enabled, are bound to the canonical CSR identity.
    Read in chronological order on a cold build. Random reads do not require
    replaying the prefix once there is a verified boundary.
    """
    def __init__(self, source, candle, budget):
        self.source = source
        self.store = FactorizedSparseRowStore(source, candle, torch.device("cpu"),
                                             budget_bytes=budget)
        self.shape = tuple(source.shape[1:])
        self.directory = None
        root = os.environ.get("STOCKAGENT_DECISION_PREFIX_CACHE")
        if root:
            if self.store.disk is None:
                raise ValueError("prefix storage requires the bound normalized CSR identity")
            self.directory = admit_output(Path(root), "cache") / ABI / self.store.disk.root.name
            self.directory.mkdir(parents=True, exist_ok=True)
        self.states = {}
        self.tiles = {}
        self.hits = self.built = 0
        self.cursor = 0
        self.accum = None

    def _advance(self, end):
        stocks, features = self.shape
        if self.accum is None:
            self.accum = np.zeros((stocks, features+1), dtype="<f8")
        raw = self.accum.reshape(-1)
        for x, zero in self.store.slices(np.arange(self.cursor,end), streaming=True):
            width = x.shape[0] // stocks
            boundaries = x.crow_indices().numpy()
            columns = x.col_indices().numpy()
            values = x.values().numpy()
            zero = zero.numpy().reshape(width, stocks)
            for t in range(width):
                offsets = boundaries[t*stocks:(t+1)*stocks+1]
                part = slice(int(offsets[0]),int(offsets[-1]))
                index = np.repeat(np.arange(stocks, dtype=np.int64)*(features+1), np.diff(offsets))
                index += columns[part]
                # CSR has one coordinate per stock and logical column.
                # Repeated sessions are never included in the source prefix.
                raw[index] += values[part]
                self.accum[:, -1] += zero[t]
        self.cursor = end
        self.built += 1

    def _file(self, end):
        return self.directory / f"before-{end:06d}.npz"

    def _persist(self):
        dest = self._file(self.cursor)
        metadata = dict(end=self.cursor, abi=ABI, source=self.directory.name,
                        sha256=hashlib.sha256(self.accum).hexdigest())
        with tempfile.NamedTemporaryFile(dir=self.directory, delete=False) as handle:
            np.savez(handle, values=self.accum, metadata=json.dumps(metadata, sort_keys=True))
            temp = Path(handle.name)
        os.replace(temp,dest)

    def _read(self, end):
        with np.load(self._file(end),allow_pickle=False) as archive:
            x = archive["values"]
            header = json.loads(str(archive["metadata"].item()))
        if (x.shape != (self.shape[0], self.shape[1]+1) or x.dtype != np.dtype("<f8")
                or header != dict(end=end, abi=ABI, source=self.directory.name,
                                  sha256=hashlib.sha256(x).hexdigest())):
            raise ValueError("damaged or incompatible feature prefix")
        self.hits += 1
        return x

    def _remember(self, end, totals):
        # GPU multiplies an average rather than a potentially very large sum.
        with torch.inference_mode(False), torch.no_grad():
            self.states[end] = torch.from_numpy(((totals[:,:-1]+totals[:, -1:])/end).astype("f4"))

    def previous_tiles(self, end, count, candle):
        """Combine disjoint intervals, without subtracting pre-window history.

        A past event outside a bounded run cannot affect even a rounding bit.
        Store each 64-session tile once per worker, never a learned activation.
        """
        self.store.validate_preprocessing(self.source,candle)
        if count < 1 or count*STRIDE > end or end > self.source.shape[0] or end%STRIDE:
            raise ValueError("invalid bounded history interval")
        parts = []
        with torch.inference_mode(False), torch.no_grad():
            for stop in range(end-(count-1)*STRIDE,end+1,STRIDE):
                if stop not in self.tiles:
                    saved = self.cursor,self.accum
                    try:
                        self.cursor,self.accum = stop-STRIDE,None
                        self._advance(stop)
                        values = (self.accum[:,:-1]+self.accum[:,-1:])/STRIDE
                        self.tiles[stop] = torch.from_numpy(values.astype("f4"))
                    finally:
                        self.cursor,self.accum = saved
                parts.append(self.tiles[stop])
            value=parts[0].clone()
            for part in parts[1:]:
                value.add_(part)
            return value.div_(count)

    def before(self, end, candle):
        self.store.validate_preprocessing(self.source, candle)
        if end <= 0 or end > self.source.shape[0] or end % STRIDE:
            raise ValueError("invalid feature prefix boundary")
        if end not in self.states:
            if self.directory is None:
                while self.cursor < end:
                    self._advance(self.cursor+STRIDE)
                    self._remember(self.cursor,self.accum)
            elif self._file(end).is_file():
                # Atomic publication makes existing snapshots immutable.
                # Never serialize readers behind an unrelated later-date build.
                self._remember(end,self._read(end))
            else:
                with _cache_writer_lock(self.directory):
                    if self._file(end).is_file():
                        self._remember(end,self._read(end))
                    else:
                        if self.cursor > end:
                            self.cursor, self.accum = 0, None
                        for p in range(end-STRIDE,self.cursor,-STRIDE):
                            if self._file(p).is_file():
                                self.accum, self.cursor = self._read(p), p
                                break
                        while self.cursor < end:
                            self._advance(self.cursor+STRIDE)
                            self._persist()
                        self._remember(end,self.accum)
        return self.states[end]


def prefix_bank(model, source):
    bank = model.__dict__.get("_decision_prefix")
    if bank is None:
        bank = PrefixBank(source,model.candle_encoder,model.factorized_sparse_cache_bytes)
        object.__setattr__(model,"_decision_prefix",bank)
    bank.store.validate_preprocessing(source,model.candle_encoder)
    return bank
