"""Verified native-contract inputs for the two-sided one-lot value policy."""
from dataclasses import replace
import json
from pathlib import Path

import numpy as np
from downloader.artifact_io import sha256_file
from stockagent.data.futures_feature_hierarchy import axis_hash

CONTRACT = "tw_native_one_lot_entry_exit_cash_value_v1"
NATIVE_WIDTH = 28
FORECAST_WIDTH = 9
CALENDAR_FEATURE = "taifex_decision_weekday"


def calendar_only_panel(panel):
    # The panel's original dates, symbol order and execution masks still own
    # the walk-forward and account axes. The neural actor reads native futures.
    days=np.asarray(panel.dates).astype("datetime64[D]")
    weekday=((days.astype("i8")+3)%7).astype("f4")
    features=np.broadcast_to(weekday[:,None,None],(len(days),len(panel.symbols),1))
    return replace(panel,features=features,feature_names=[CALENDAR_FEATURE])


def read_source(path,digest):
    root=Path(path)
    if sha256_file(root)!=digest:raise ValueError("one-lot value manifest changed")
    m=json.loads(root.read_bytes())
    if m.get("contract")!=CONTRACT or m.get("native_width")!=NATIVE_WIDTH or m.get("forecast_width")!=FORECAST_WIDTH:
        raise ValueError("unsupported one-lot value dataset")
    return m


def load_source(path,digest):
    m=read_source(path,digest);root=Path(path).parent
    out={}
    for name,dtype,shape in (("slots","int16",(m["days"],m["lanes"])),
        ("values","float16",(m["days"],m["lanes"],NATIVE_WIDTH+FORECAST_WIDTH))):
        p=root/(name+".npy")
        if sha256_file(p)!=m["arrays"][name]:raise ValueError("one-lot value array changed: "+name)
        a=np.load(p,mmap_mode="c",allow_pickle=False)
        if a.shape!=shape or a.dtype!=np.dtype(dtype):raise ValueError("one-lot value array ABI changed")
        out[name]=a
    return out


def verify_native_account(panel,config,snapshot_sha=None):
    f = getattr(getattr(config, "training", None), "financial_transformer", None)
    if getattr(f, "adaptive_market_manifest_path", None):
        from stockagent.data.adaptive_market import verify_snapshot
        return verify_snapshot(panel, config, snapshot_sha)
    path=getattr(f,"futures_one_lot_manifest_path",None)
    margin_path=getattr(f,"futures_margin_price_manifest_path",None)
    if margin_path:
        from stockagent.data.futures_margin_price import read_manifest
        m=read_manifest(margin_path,f.futures_margin_price_manifest_sha256)
        if m["reference_capital"]!=config.trading.tw_futures_portfolio_integer_initial_capital:
            raise ValueError("margin-price first-lot reference capital differs from the configured account")
    elif path:
        m=read_source(path,f.futures_one_lot_manifest_sha256)
    else:
        return
    daily=panel.stock_context_futures_portfolio_daily
    if (panel.feature_names!=[CALENDAR_FEATURE] or axis_hash(np.asarray(daily.dates).astype("datetime64[D]"))!=m["date_sha256"]
            or axis_hash(daily.symbols)!=m["slot_sha256"] or not np.array_equal(daily.dates,panel.dates)):
        raise ValueError("native policy calendar, feature source or contract ordering differs")
    if snapshot_sha is not None:
        if m["snapshot_sha256"]!=snapshot_sha:raise ValueError("native policy belongs to a different execution snapshot")
    else:
        # Require the same active rows and native decision values for a freshly
        # rebuilt account, using the snapshot's ordinary NPY representation.
        import hashlib
        for key,arr in (("candidate_mask",daily.candidate_mask),("candidate_features",daily.candidate_features)):
            h=hashlib.sha256()
            class Writer:
                def write(self,b):h.update(b);return len(b)
                def flush(self):pass
            np.lib.format.write_array(Writer(),np.asarray(arr),allow_pickle=False)
            if h.hexdigest()!=m["decision_source"][key]:raise ValueError("native decision inputs differ: "+key)
        if sha256_file(config.trading.tw_futures_portfolio_entry_clock_path)!=m["entries_sha256"]:
            raise ValueError("native policy entry-clock source differs")
