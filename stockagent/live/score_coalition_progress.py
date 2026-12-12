"""Small restartable cache of evaluated whole-market coalitions, not of model inputs."""
import io
from time import monotonic

import numpy as np


class PacketYield(RuntimeError):
    def __init__(self,n,stage="coalitions"):
        self.completed=n
        self.stage=stage
        super().__init__("bounded coalition packet")


class CoalitionProgress:
    def __init__(self,path,key,mask,count,deadline,allowed,clock=monotonic):
        self.path,self.key,self.mask,self.count=path,key,mask,count
        self.deadline,self.allowed,self.clock=deadline,allowed,clock
        self.data={};self.last=clock();self.dirty=False
        if path.resolve()!=path:raise ValueError("redirected coalition checkpoint")
        if path.is_file():
            with np.load(path,allow_pickle=False) as f:
                if str(f["key"].item())!=key:return  # older latest-only rolling job
                keys,values=f["coalitions"],f["scores"]
                if (keys.ndim!=1 or keys.dtype!=np.int32 or len(set(keys.tolist()))!=len(keys)
                    or values.dtype!=np.float32 or values.shape!=(len(keys),len(mask))
                    or np.any(keys<0) or np.any(keys>=2**count) or not np.isfinite(values[:,mask]).all()):
                    raise ValueError("invalid coalition checkpoint")
                self.data={int(c):v for c,v in zip(keys,values,strict=True)}

    def get(self,c):
        v=self.data.get(c)
        return None if v is None else v.astype(np.float64)  # restore native score before FP64 Shapley reductions

    def add(self,c,score):
        self.data[c]=np.asarray(score,np.float32);self.dirty=True
        if self.clock()-self.last>=10:self.flush()

    def before(self):
        if not self.allowed() or self.deadline is not None and self.clock()>=self.deadline-2.:
            self.flush();raise PacketYield(len(self.data))

    def flush(self):
        if not self.dirty:return
        from downloader.artifact_io import atomic_write_bytes
        tmp=io.BytesIO()
        np.savez_compressed(tmp,key=np.array(self.key),coalitions=np.array(list(self.data),np.int32),scores=np.stack(list(self.data.values())))
        atomic_write_bytes(self.path,tmp.getvalue(),mode=0o600,durable=True)
        self.last=self.clock();self.dirty=False

    def discard_verified_work(self):
        if self.path.is_file() and self.path.resolve()==self.path:
            with np.load(self.path,allow_pickle=False) as f:matches=str(f["key"].item())==self.key
            if matches:self.path.unlink()


class GradientProgress:
    """Checkpoint complete quadrature nodes only, preserving FP64 accumulated cells."""
    def __init__(self,path,key,nodes,deadline,allow,clock=monotonic):
        self.path,self.key,self.nodes,self.deadline,self.allow,self.clock=path,key,nodes,deadline,allow,clock
        self.last=clock();self.last_cost=0.;self.saved=0
        if path.resolve()!=path:raise ValueError("redirected gradient checkpoint")

    def restore(self,areas,missing):
        import torch
        if not self.path.is_file():return 0
        with np.load(self.path,allow_pickle=False) as f:
            if str(f["key"].item())!=self.key:return 0
            pos=int(f["pos"].item());ids=f["idx"].tolist();lost=f["missing"].tolist()
            if not 0<=pos<=self.nodes or ids!=list(areas) or not set(lost)<=set(ids):
                raise ValueError("invalid gradient cursor")
            cells=f["cells"]
            if (cells.shape!=(len(ids),*areas[ids[0]].shape) or cells.dtype!=np.float64):
                raise ValueError("gradient checkpoint axes differ")
            for k,i in enumerate(ids):areas[i].copy_(torch.from_numpy(cells[k]))
            missing.update(lost);self.saved=pos
            return pos

    def save(self,pos,areas,missing):
        if pos==self.saved:return
        from downloader.artifact_io import atomic_write_bytes
        tmp=io.BytesIO()
        np.savez_compressed(tmp,key=np.array(self.key),pos=np.int64(pos),idx=np.asarray(list(areas),np.int32),
             missing=np.asarray(sorted(missing),np.int32),cells=np.stack([t.detach().cpu().numpy() for t in areas.values()]))
        atomic_write_bytes(self.path,tmp.getvalue(),mode=0o600,durable=True);self.saved=pos;self.last=self.clock()

    def before(self,pos,areas,missing):
        now=self.clock()
        if not self.allow() or now>=self.deadline-max(2.,min(30.,self.last_cost)):
            self.save(pos,areas,missing);raise PacketYield(pos,"gradient_nodes")
        self.node_start=now

    def completed(self,pos,areas,missing):
        self.last_cost=self.clock()-self.node_start
        if pos==self.nodes or self.clock()-self.last>=14:self.save(pos,areas,missing)

    def discard_verified_work(self):
        if self.path.is_file():
            with np.load(self.path,allow_pickle=False) as f:matched=str(f["key"].item())==self.key
            if matched:self.path.unlink()
