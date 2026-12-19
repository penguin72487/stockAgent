"""Post-selection latent scores. Nothing in this module feeds the trading policy."""
import numpy as np
import torch

from stockagent.models.market_jepa import HORIZONS, Forecast, diagnostics


@torch.inference_mode()
def score_split(model, features, alive, rows, *, block=16):
    """Score each pair once even when it straddles two I/O blocks.

    Use only source-date stock availability. This measures the representation,
    separately from executable futures contracts, fills and after-cost NAV.
    """
    rows = np.asarray(rows, dtype=np.int64)
    if (rows.ndim != 1 or not len(rows) or rows[0] < 0 or rows[-1] >= len(alive)
            or not (np.diff(rows) == 1).all() or block < 1):
        raise ValueError("need one contiguous, nonempty split")
    if model.training or any(m.training for m in model.modules()):
        raise ValueError("require a frozen evaluation model")
    codec = model.decision_rate
    world = codec.world
    total = 0
    tail = None
    pooled = []

    def score(packet, stop):
        n = len(packet.inputs)
        valid = torch.ones(n, device=packet.inputs.device, dtype=torch.bool)
        # The slow teacher may lag the online encoder. Also compare against
        # holding the exact state available to the predictor, delta=0.
        no_change = packet._replace(
            future_assets=packet.assets.unsqueeze(2).expand_as(packet.future_assets),
            future_factors=packet.factors.unsqueeze(2).expand_as(packet.future_factors))
        return torch.stack([world.objective(p, valid, rows[stop-n:stop])[1]
                            for p in (packet, no_change)])

    for i in range(0, len(rows), block):
        ids = rows[i:i+block]
        h = codec.source_rows(model, features, ids)
        x = codec.decode(codec.pack(h).value).float()
        mask = torch.as_tensor(np.asarray(alive[ids]), device=x.device, dtype=torch.bool)
        _, packet = world.predict(x.masked_fill(~mask[..., None], 0.), mask)
        pooled.append(packet.factors.flatten(1)[mask.sum(1) > 1].cpu().double())
        if tail is not None:
            # Remove within-tail contributions before counting the extended block.
            total = total - score(tail, i)
            packet = Forecast(*(torch.cat((a,b)) for a,b in zip(tail,packet,strict=True)))
        total = total + score(packet, i+len(ids))
        tail = Forecast(*(x[-max(HORIZONS):].clone() for x in packet))
    if not torch.isfinite(total).all():
        raise ValueError("nonfinite JEPA audit")
    scores, online = map(diagnostics, total.cpu().tolist())
    for h in HORIZONS:
        key = f"jepa_{h}d_"
        for kind, err, base in (("asset","prediction","persistence"),
                                ("factor","factor","factor_persistence"),
                                ("raw","unconditioned","unchanged")):
            den = scores[key+base]
            scores[key+kind+"_skill"] = 1. - scores[key+err]/den if den > 1.e-12 else None
            den = online[key+err]
            scores[key+kind+"_online_persistence"] = den
            scores[key+kind+"_online_skill"] = 1. - scores[key+err]/den if den > 1.e-12 else None
    z = torch.cat(pooled)
    if len(z) > 1:
        spectrum = torch.linalg.svdvals(z-z.mean(0)).square()
        energy = spectrum.sum().item()
        scores["factor_effective_rank"] = (
            energy**2/spectrum.square().sum().item() if energy > 1.e-12 else None)
    scores["scope"] = "frozen evaluation, source-date alive stocks, within-split pairs"
    scores["target"] = world.mode
    return scores
