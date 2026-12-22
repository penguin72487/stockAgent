"""Opening lane ownership and restore coverage. No API, live proofs or model runs."""
from datetime import datetime
from time import perf_counter
import os,sys
from pathlib import Path
import torch
import numpy as np
import pytest
from stockagent.live import score_attribution_worker as w
from stockagent.live.completed_inference_cache import identity_digest
from stockagent.data import factorized_panel as f

def view(t):
    return t.view(torch.int32).clone()

@pytest.fixture
def pair(tmp_path,monkeypatch):
    raw=np.array([[[-0.,1.],[1.,2.],[2.,3.]],[[4.,5.],[-0.,7.],[8.,9.]]],dtype='f4')
    common=np.ones((2,1),dtype='f4')
    state={'open':0,'changed':False,'generation':1}
    class Panel:
        def __init__(self,root,manifest,base,symbols,**kw):
            state['open']+=1
            self.symbol_indices=symbols;self.base=raw;self.common=common;self.shape=(2,3,4)
        def compact_transfer_rectangles(self,rows):
            yield np.array([0,1]),np.array([0,1,2]),np.array([2]),np.array([[-0.,0.,1.],[2.,3.,4.]],dtype='f4').reshape(2,3,1)
    def witness(*args,verify):
        return tmp_path,[(tmp_path,state['generation']+int(bool(state['changed'] and not verify)))]
    contract=dict(root=str(tmp_path),manifest={},base={},date_offset=0)
    monkeypatch.setattr(f,'FactorizedPanelFeatures',Panel)
    monkeypatch.setattr(w,'_factorized_source_readset',witness)
    monkeypatch.setattr(w,'read_object',lambda *args:contract)
    monkeypatch.setattr(w,'_base',lambda *args:raw)
    from collections import OrderedDict
    monkeypatch.setattr(w,'_WINDOW_WORK',OrderedDict())
    window=dict(kind='factorized_members',rows=[0,1],symbol_indices=[0,1,2],factorized=identity_digest(contract))
    job=dict(window=window,window_dates=['a','b'],symbols=['x','y','z'],features=['A','B','C','D'])
    return state,job

def test_cross_market_ownership(pair,tmp_path):
    state,job=pair
    scratch={}
    def local(j=job):return w.load_window(tmp_path,j,'cpu',_scratch=scratch)
    work=local()
    old=view(work)
    assert old[-1,1,0]==-2147483648
    assert not w._WINDOW_WORK
    for c in (0,2,0,3):
        def check(t):
            assert t is work
            assert torch.equal(view(t[-1,:,c]),view(torch.tensor([4.,-0.,7.])))
            return 4
        assert w._opening_overlay(work,dict(column=c,values=[4.,-0.,7.]),check)==4
        assert torch.equal(old,view(work))
        assert local(dict(job,market='other')) is work
    assert state['open']==1 and not w._WINDOW_WORK
    state['changed']=True
    with pytest.raises(w.StudyDeferred):local()
    state['changed']=False;state['generation']=2
    assert local() is not work and state['open']==2 and len(scratch)==1

def test_shared_reader_hot(pair,tmp_path):
    state,job=pair
    public=w.load_window(tmp_path,job,'cpu')
    saved=view(public)
    scratch={}
    work=w.load_window(tmp_path,job,'cpu',_scratch=scratch)
    assert state['open']==1 and work.data_ptr()!=public.data_ptr()
    assert w._opening_overlay(work,dict(column=1,values=[2.,0.,1.]),lambda _:55)==55
    assert torch.equal(saved,view(public))
    assert w.load_window(tmp_path,job,'cpu') is public
    public[0,0,1]=123.
    assert torch.equal(saved,view(work))
    assert w.load_window(tmp_path,job,'cpu') is not public and state['open']==2
    state['changed']=True
    with pytest.raises(w.StudyDeferred):w.load_window(tmp_path,job,'cpu',_scratch={})

def test_changed_during_decode(pair,tmp_path):
    state,job=pair
    state['changed']=True
    zz={}
    with pytest.raises(w.StudyDeferred):w.load_window(tmp_path,job,'cpu',_scratch=zz)
    assert not zz and not w._WINDOW_WORK

def test_dense_unchanged(pair,tmp_path):
    state,job=pair
    with pytest.raises(w.StudyDeferred):
        w.load_window(tmp_path,{**job,'window':{'kind':'dense','base':{}}},'cpu',_scratch={})
    with pytest.raises(ValueError):
        w.load_window(tmp_path,{**job,'window':{**job['window'],'overlay':{}}},'cpu',_scratch={})

@pytest.mark.parametrize("column,values",[(1,[1.,float('nan'),2]),(4,[1.,2.,3.]),(-1,[1,2,3]),(True,[1.,2.,0.]),(2,[1.,2.])])
def test_invalid_overlay(pair,tmp_path,column,values):
    _,job=pair
    z=w.load_window(tmp_path,job,'cpu',_scratch={});saved=view(z)
    with pytest.raises(w.StudyDeferred):w._opening_overlay(z,dict(column=column,values=values),lambda _:0)
    assert torch.equal(saved,view(z))

def test_failure_restore(pair,tmp_path):
    _,job=pair
    z=w.load_window(tmp_path,job,'cpu',_scratch={});saved=view(z)
    def failing(t):raise RuntimeError
    def mutating(t):t[-1,:,0].fill_(3.)
    with pytest.raises(RuntimeError):w._opening_overlay(z,dict(column=0,values=[3.,1.,7.]),failing)
    assert torch.equal(saved,view(z))
    with pytest.raises(w.StudyDeferred):w._opening_overlay(z,dict(column=0,values=[3.,1.,7.]),mutating)
    assert torch.equal(saved,view(z))

def test_lane_end_to_end(pair,tmp_path,monkeypatch):
    state,job=pair
    chain=[('A',0),('A',1),('B',2)]
    original=view(w.load_window(tmp_path,job,'cpu',_scratch={}))
    seen=[]
    agenda=[(1.,m,[i for i,(name,col) in enumerate(chain) if name==m])for m in ('A','B')]
    monkeypatch.setattr(w,'_ordered_candidates',lambda *args:[('2026-12-18',{})])
    monkeypatch.setattr(w,'_pending_opening_day',lambda *args,**kw:agenda)
    monkeypatch.setattr(w,'write_private_json',lambda *args:None)
    def probe(i):
        market,column=chain[i]
        return {**job,'market':market,'window':{**job['window'],'overlay':dict(column=column,values=[3.,1.,-0.])}}
    monkeypatch.setattr(w,'_prove_object',probe)
    monkeypatch.setattr(w,'_manifest_targets',lambda _:(np.array([3.,1.,-0.],dtype='f4'),np.ones((3,),dtype='bool'),[]))
    def make(j,mask):
        column=j['window']['overlay']['column']
        def score(t):
            s=original.clone()
            s[-1,:,column]=view(torch.tensor([3.,1.,-0.]))
            assert torch.equal(view(t),s)
            return t[-1,:,column].clone()
        score.evaluated_code_sha256='f'*64
        return score
    monkeypatch.setattr(w,'_load_forward',make)
    def accept(root,j,**kwargs):
        assert kwargs['exact'] and kwargs['maximum_error']==0.
        seen.append((j['market'],j['window']['overlay']['column']))
        return dict(status='verified')
    monkeypatch.setattr(w,'commit_score_proof',accept)
    out=w.verify_recent_opening_scores(tmp_path,[],deadline=perf_counter()+30,clock=lambda:datetime.fromisoformat('2026-12-21T17:12:00+08:00'))
    assert out=={'verified':3} and seen==chain and state['open']==2 and not w._WINDOW_WORK
