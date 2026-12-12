"""Reconcile frozen dual-clock ledgers and publish the Fold 14 signed comparison."""
from __future__ import annotations

import json
from pathlib import Path

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib import font_manager
import numpy as np
import pandas as pd

from downloader.artifact_io import atomic_write_json, sha256_file

REPO = Path(__file__).resolve().parents[1]
MARKETS = REPO / "artifacts/markets"
ROOT = MARKETS / "tw_futures_asymmetric_payoff_20261212_v1"
EARLY = MARKETS / "tw_futures_opportunity_books_20261211_v1"
HYBRID = MARKETS / "tw_futures_consensus_collateral_20261211_v1"


def read(path):
    return json.loads(path.read_bytes())


def compare(year):
    dest=ROOT/"research"/year
    reference=read(ROOT/"request.json")
    subject=read(dest/"results.json")
    assert sha256_file(ROOT/"request.json")==subject["request"]["sha256"]
    assert sha256_file(dest/"directional.json")==subject["directional"]["sha256"]
    assert sha256_file(dest/"decision-returns.csv")==subject["daily"]["sha256"]
    assert sha256_file(dest/"pnl-by-side-and-clock.csv")==read(ROOT/"research/diagnostics.json")["periods"][year]["file"]["sha256"]
    frame=pd.read_csv(dest/"decision-returns.csv",index_col="date",float_precision="round_trip")
    assert len(frame)==subject["days"] and frame.index.is_unique and frame.index.is_monotonic_increasing
    signed=read(dest/"directional.json")["cases"]
    metrics={**subject["benchmarks"],**{k:v["metrics"] for k,v in subject["cases"].items()}}
    ids={"TX":"TX", "fourfold":"4x","stock":"Unit MGDA"}
    for number,folder in ((146,EARLY),(152,HYBRID)):
        path=folder/"research"/year
        prev=read(path/"results.json")
        daily=pd.read_csv(path/"decision-returns.csv",index_col="date",float_precision="round_trip")
        assert frame.index.equals(daily.index)
        for k in daily:
            if k in frame:
                np.testing.assert_allclose(frame[k],daily[k],rtol=0,atol=2.e-13)
            else:
                frame[k]=daily[k]
        for i,k in enumerate(read(folder/"request.json")["case_order"],number):
            case=k.partition("/")[2]
            ids[case]=str(i)
            metrics[case]=prev["cases"][case]["metrics"]
    for i,k in enumerate(reference["case_order"],153):
        ids[k.partition("/")[2]]=str(i)
    signed.update(read(HYBRID/"research"/year/"directional.json")["cases"])
    simple=np.expm1(frame)
    tx=simple["TX"]
    masks={"up":tx>0,"down":tx<0}
    pnl=pd.read_csv(dest/"pnl-by-side-and-clock.csv",float_precision="round_trip")
    assert not pnl.duplicated(["date","case","clock"]).any()
    out=[]; contributions=[]
    for key,label in ids.items():
        values=simple[key]
        stats=metrics[key]
        np.testing.assert_allclose(np.expm1(frame[key].sum()),stats["cumulative_return"],atol=1.e-7,rtol=1.e-6)
        row=dict(period=year,case=key,number=label,**stats)
        for name,mask in masks.items():
            ref=signed[key][name]
            np.testing.assert_allclose([values[mask].corr(tx[mask]),values[mask].mean()],
                                       [ref["rho"],ref["mean"]],atol=1.e-11,rtol=0)
            row.update({name+"_"+k:ref[k] for k in ("rho","mean","days","positive_days","valid_replicates")})
            row[name+"_low"],row[name+"_high"]=ref["rho_ci95"]
            row[name+"_beta"]=values[mask].cov(tx[mask])/tx[mask].var()
        row["both_mean_positive"]=row["up_mean"]>0 and row["down_mean"]>0
        row["directional"]=row["up_rho"]>0 and row["down_rho"]<0
        row["four_above_tx"]=all(stats[k]>metrics["TX"][k] for k in ("cumulative_return","sharpe","sortino","max_drawdown"))
        row["lower_simultaneous"]=subject["cases"].get(key,{}).get("simultaneous_lower_95")
        out.append(row)
        if key in ("TX","stock"):
            continue
        part=pnl[pnl.case==key].copy()
        assert set(part.clock)=={845,900}
        assert part.groupby("date").size().eq(2).all()
        # Event-only days move to the next trading date for performance while
        # their original fee/lot receipts stay on their original dates.
        acct=part.groupby("date").sum(numeric_only=True)
        target=frame.index[frame.index.searchsorted(acct.index)]
        denom=acct.prior_equity.groupby(target).first()
        cols=["net","gap_long","gap_short","corporate_cash","session_long","session_short","terminal_adjustment","commission","tax","residual_twd"]
        data=acct[cols].groupby(target).sum().div(denom,axis=0)
        data["long"]=acct.long_notional.loc[frame.index]/denom
        data["short"]=acct.short_notional.loc[frame.index]/denom
        np.testing.assert_allclose(values,data.net,atol=1.e-12,rtol=0)
        for name,mask in masks.items():
            contributions.append(dict(period=year,number=label,case=key,side=name,**data.loc[mask].mean().to_dict()))
    return frame,out,contributions


def graph(series, table):
    for style in ("Regular","Bold"):
        font=Path("/usr/share/fonts/opentype/noto")/("NotoSansCJK-"+style+".ttc")
        if font.exists():
            font_manager.fontManager.addfont(font)
    plt.rcParams.update({"font.family":["Noto Sans CJK JP","DejaVu Sans"],"font.size":11,"axes.spines.top":False,
                         "axes.spines.right":False,"axes.spines.left":False,"axes.spines.bottom":False,
                         "text.color":"#15273b","xtick.color":"#596c80","ytick.color":"#596c80"})
    names={"TX":"大台一口","stock":"現股 Unit MGDA","fourfold":"原四倍","#150":"#150 一致加碼",
           "#161":"#161 獲利與保護分帳","#162":"#162 第二時鐘補償"}
    colors=["#5e6c7a","#694aa4","#3984ba","#c98b3e","#007665","#ca4b45"]
    fig,axes=plt.subplots(2,2,figsize=(14,8.4),gridspec_kw={"height_ratios":[1.26,1.]})
    fig.subplots_adjust(left=.066,right=.966,hspace=.4,wspace=.18,top=.825,bottom=.115)
    fig.text(.06,.948,"兩個年份，兩種市場反應",weight="bold",fontsize=21)
    fig.text(.06,.91,"第 14 折歷史重播    /    上排為費後累計淨值，下排為與大台的條件相關。右下綠底代表上漲正相關、下跌負相關。",color="#536476")
    for j, (yr,frame) in enumerate(series.items()):
        y=table[table.period==yr].set_index("number")
        top,bot=axes[:,j]
        for ax in (top,bot):
            ax.grid(color="#e5ecf2",lw=.8)
            ax.set_axisbelow(True)
        top.set_title(f"{frame.index[0]} 至 {frame.index[-1]}   ·   {len(frame)} 個交易日",loc="left",fontweight="bold",fontsize=13,pad=11)
        top.axhline(1,ls="--",color="#96a3ad",lw=1.)
        bot.set(xlim=(-1.05,1.05),ylim=(-1.05,1.08),xlabel="上漲日相關 →")
        bot.fill_between([0,1.05],-1.05,0,color="#e5f5ea",zorder=-1)
        bot.axhline(0,color="#a2b0bc",lw=1.)
        bot.axvline(0,color="#a2b0bc",lw=1.)
        bot.set_xticks(np.arange(-1,1.01,.25))
        bot.set_yticks(np.arange(-1,1.01,.5))
        top.set_ylim(.37,4.5)
        for (key,label),color in zip(names.items(),colors,strict=True):
            num={"TX":"TX","stock":"Unit MGDA","fourfold":"4x"}.get(key,key.lstrip("#"))
            d=y.loc[num]
            nav=np.r_[1.,np.exp(frame[d["case"]].cumsum())]
            top.plot(nav,label=label,color=color,lw=2.4 if num=="161" else 1.65)
            if key=="TX":
                continue
            bot.scatter(d.up_rho,d.down_rho,s=68,c=color,edgecolors="white",zorder=4)
            offset={"161":(-7,-18),"150":(0,10),"4x":(11,-8),"Unit MGDA":(-18,9),"162":(-20,-17)}[num]
            if j==0 and num=="161":
                offset=(-20,-18)
            elif j==1:
                offset={"161":(-20,12),"150":(9,4),"4x":(-8,-17),"Unit MGDA":(-35,-8),"162":(-24,9)}[num]
            bot.annotate({"Unit MGDA":"現股","4x":"原四倍"}.get(num,key),(d.up_rho,d.down_rho),
                         textcoords="offset points",xytext=offset,color=color,fontsize=11,weight="bold")
        bot.set_ylabel("下跌日相關")
        top.set_ylabel("淨值倍數")
        top.set_xlim(0,len(frame))
        ticks=np.linspace(1,len(frame),6).astype(int)
        top.set_xticks(ticks,labels=[frame.index[v-1][5:] for v in ticks])
    fig.legend(*axes[0,0].get_legend_handles_labels(),loc="upper left",bbox_to_anchor=(.055,.905),ncol=6,frameon=False,fontsize=10)
    fig.text(.066,.024,"各年獨立由 1 起算。現股 2025 年為重建序列。大台基準連續持有一口，補款不計獲利。正式前瞻尚未計分。",color="#52647b",fontsize=10)
    fig.savefig(ROOT/"research/payoff-comparison.png",dpi=150)
    plt.close(fig)


def main():
    series={};entries=[];attrib=[]
    for year in ("2025","2026"):
        frame,rows,portions=compare(year)
        series[year]=frame
        entries.extend(rows)
        attrib.extend(portions)
    table=pd.DataFrame(entries)
    table.to_csv(ROOT/"research/comparison.csv",index=False)
    pd.DataFrame(attrib).to_csv(ROOT/"research/attribution.csv",index=False)
    graph(series,table)
    audit=dict(source=sha256_file(Path(__file__)),request=sha256_file(ROOT/"request.json"),
               days={y:len(v) for y,v in series.items()},cases=len(entries)//2,
               files={n:sha256_file(ROOT/"research"/n) for n in ("comparison.csv","attribution.csv","payoff-comparison.png")})
    atomic_write_json(ROOT/"research/reconciled.json",audit)
    print(audit)


if __name__=="__main__":
    main()
