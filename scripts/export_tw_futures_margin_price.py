"""Export a frozen margin-price research policy as identifiable named coefficients."""
import argparse
import json
from pathlib import Path

import torch

from downloader.artifact_io import atomic_write_json, sha256_file
from stockagent.config import load_config
from stockagent.data.futures_margin_price import CHANNELS
from stockagent.models.futures_margin_price import FuturesMarginPricePolicy
from stockagent.training.runtime import load_checkpoint

EXPORT_CONTRACT = "tw_frozen_margin_price_coefficients_v1"


def restore_coefficients(config, document):
    f = config.training.financial_transformer
    if (document["contract"] != EXPORT_CONTRACT or
            f.futures_margin_price_manifest_sha256 != document["basis_sha256"] or
            not set(document["signals"]).issubset(CHANNELS[:4])):
        raise ValueError("incompatible frozen margin-price coefficients")
    model = FuturesMarginPricePolicy(f.futures_margin_price_manifest_path,
        f.futures_margin_price_manifest_sha256,config.data.tw_futures_portfolio_slot_count)
    with torch.no_grad():
        model.signal_weights.copy_(torch.tensor([document["signals"].get(k,0.) for k in CHANNELS[:4]]))
        model.log_risk_price.fill_(document["log_risk_price"])
    return model.requires_grad_(False).eval()


def export(config_path, checkpoint, output, stage):
    cfg=load_config(config_path)
    f=cfg.training.financial_transformer
    model=FuturesMarginPricePolicy(f.futures_margin_price_manifest_path,
        f.futures_margin_price_manifest_sha256,cfg.data.tw_futures_portfolio_slot_count)
    source_sha=sha256_file(checkpoint)
    params=load_checkpoint(checkpoint)["model_state_dict"]
    if sha256_file(checkpoint)!=source_sha:
        raise ValueError("checkpoint changed during export")
    model.load_state_dict(params,strict=True)
    model.requires_grad_(False).eval()
    signals=dict(zip(CHANNELS[:4],model.signal_weights.tolist(),strict=True))
    card=dict(contract=EXPORT_CONTRACT,stage=stage,config_sha256=sha256_file(config_path),
        checkpoint_sha256=source_sha,basis_sha256=f.futures_margin_price_manifest_sha256,
        signals={k:v for k,v in signals.items() if v!=0.},log_risk_price=model.log_risk_price.item())
    # Load the serialized representation back before publishing it. Equality of
    # both full parameter tensors also covers any narrower execution mask.
    frozen=restore_coefficients(cfg,json.loads(json.dumps(card,allow_nan=False)))
    for a,b in zip(model.parameters(),frozen.parameters(),strict=True):
        torch.testing.assert_close(a,b,rtol=0,atol=0)
    slots=model.slot_count;n=len(model.slots)
    with torch.inference_mode():
        for rows in torch.arange(n).split(32):
            s=model.slots.index_select(0,rows).long()
            mask=torch.zeros((len(rows),slots+1),dtype=torch.bool).scatter_(1,s,s<slots)[:,:slots]
            context=dict(hierarchy_row=rows,candidate_mask=mask)
            original=model(rows,portfolio_context=context)
            rebuilt=frozen(rows,portfolio_context=context)
            if not torch.equal(original,rebuilt):raise ValueError("frozen requests changed")
    card.update(decisions_verified=n,maximum_action_error=0.,stored_scalars=1+len(card["signals"]))
    atomic_write_json(output,card)


if __name__=="__main__":
    parser=argparse.ArgumentParser()
    for key in ("config","checkpoint","output"):parser.add_argument("--"+key,type=Path,required=True)
    parser.add_argument("--stage",choices=["engineering","completed"],required=True)
    args=parser.parse_args()
    torch.set_num_threads(1)
    export(args.config,args.checkpoint,args.output,args.stage)
