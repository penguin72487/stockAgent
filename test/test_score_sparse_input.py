"""Dense reference on finite coded members; cover all-zero, signed zero and common views."""
import torch
import numpy as np
import pytest
from stockagent.live.score_attribution_worker import _factorized_window_rows as rows

@pytest.mark.parametrize("kind",["dense","sparse","empty"])
@pytest.mark.parametrize("cw",[0,2])
def test_compact_clean(kind,cw):
    rng=np.random.default_rng(506)
    base=np.array([[[1.,np.nan],[-0.,np.inf],[-np.inf,+0.]],[[1.,-1.],[3.,-0.],[2.,4.]]],dtype='f4')
    common=np.array([[np.inf,-0.],[np.nan,-np.inf]],dtype='f4')[:,:cw]
    members=rng.normal(size=(3,3,512)).astype('f4')
    if kind in ('sparse','empty'):members.fill(0.)
    if kind!='empty':
        members[1,:,3]=-0.
        members[0,0,12]=np.float32(1.e-37)
        members[0,2,16]=np.float32(-3.5)
    idx=np.array([1,0,1])
    class Source:
        shape=(2,3,1026+cw)
        symbol_indices=np.array([2,0,1])
        def compact_transfer_rectangles(self,r):
            assert np.array_equal(idx,r)
            yield np.array([2,1,0]),np.array([1,2,0]),np.arange(2,1026,2),members
    f=Source();f.base=base;f.common=common
    base.setflags(write=False);common.setflags(write=False);members.setflags(write=False)
    expected=np.zeros((3,*f.shape[1:]),dtype='f4')
    expected[...,:2]=base[idx[:,None],f.symbol_indices[None,:]]
    expected[...,1026:]=common[idx,None,:]
    for d,s,c,m in f.compact_transfer_rectangles(idx):
        expected[np.ix_(d,s,c)]=m
    oracle=torch.from_numpy(expected).nan_to_num_(nan=0.,posinf=0.,neginf=0.)
    v=rows(f,idx)
    assert v.dtype==torch.float32 and v.is_contiguous()
    assert torch.equal(v.view(torch.int32),oracle.view(torch.int32))
