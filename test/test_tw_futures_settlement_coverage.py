from datetime import date
import hashlib
import json

import polars as pl
import pytest

from stockagent.data.tw_futures_settlement_coverage import prior_scoped_reviews, settlement_watermark


def test_review_keeps_original_contract_scope_and_does_not_advance_gaps(tmp_path):
    day=date(2026,12,10)
    folder=tmp_path/"settlement-coverage-reviews"/str(day)
    objects=folder/"objects"
    objects.mkdir(parents=True)

    def save(data):
        digest=hashlib.sha256(data).hexdigest()
        (objects/digest).write_bytes(data)
        return {"sha256":digest}

    original=pl.DataFrame({"contract":["202612"],"product":["TX"],"date":[day]})
    temp=tmp_path/"coverage.parquet"
    original.write_parquet(temp)
    member=save(temp.read_bytes())
    review=save(json.dumps({"coverage":member}).encode())
    (folder/"index.json").write_text(json.dumps({"review":review}))
    evidence={"date":str(day),"review_sha256":review["sha256"],"financial_admission":False}
    prior={"scoped_no_reported_final_settlements":[evidence],"decision_dates":[str(day)],"through":str(day)}
    # A later collection gains a newly seen key on an already sealed date.
    pl.concat([original,original.with_columns(product=pl.lit("ETF"))]).write_parquet(temp)
    def verify(base,d,cover):
        assert d==day and cover.equals(original)
        return evidence,[objects/member["sha256"]]
    accepted,paths=prior_scoped_reviews(tmp_path,prior,verify)
    assert accepted==[evidence] and len(paths)==1
    (objects/member["sha256"]).write_bytes(temp.read_bytes())
    with pytest.raises(ValueError,match="changed"):
        prior_scoped_reviews(tmp_path,prior,verify)


def test_newer_settlement_manifest_cannot_bridge_an_earlier_gap_or_missing_review():
    dates=["2026-12-09","2026-12-10","2026-12-11","2026-12-14"]
    def release(day):
        return dict(status="complete",requested_start_date=day,requested_end_date=day,scope="all_listed_futures")
    releases=list(map(release,[dates[0],dates[2]]))
    through=lambda reviews:settlement_watermark(dates,date(2026,12,8),date(2026,12,14),releases,reviews)
    assert through([])==date(2026,12,9)
    proof=[{"date":dates[1]}]
    assert through(proof)==date(2026,12,11)
    releases.append({**release(dates[3]),"status":"incomplete"})
    assert through(proof)==date(2026,12,11)
    releases.append({**release(dates[3]),"scope":"index_futures_only"})
    with pytest.raises(ValueError):
        through(proof)
