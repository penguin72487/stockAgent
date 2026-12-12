"""Compiled path selectors; preserve component glob and hidden-file semantics."""
from functools import lru_cache
import fnmatch
from pathlib import Path
import re


@lru_cache(maxsize=None)
def compile_selector(pattern,kind):
    if kind=='exact':return lambda path:(path.removesuffix('.source.json')==pattern
        if pattern.endswith('.parquet') else path==pattern)
    if kind in ('flat','flatfiles'):
        prefix=str(Path(pattern).parent)+'/'
        def flat(path):
            return (path.startswith(prefix) and '/' not in path[len(prefix):]
                    and path.endswith(('_features.parquet','_features.parquet.manifest.json','_features.parquet.source.json')))
        return flat
    pieces=(pattern+'*' if kind=='pattern' else pattern).split('/')
    position=next((i for i,p in enumerate(pieces) if any(c in p for c in '*?[')),len(pieces))
    if position==len(pieces):return lambda path:path.removesuffix('.source.json')==pattern
    prefix='/'.join(pieces[:position])+'/'
    tail=pieces[position:]
    compiled=[None if p=='**' else re.compile(fnmatch.translate(p)).match for p in tail]
    def match(parts,i=0,j=0):
        if j==len(compiled):return i==len(parts)
        if compiled[j] is None:
            return any(match(parts,k,j+1) for k in range(i,len(parts)+1))
        return i<len(parts) and compiled[j](parts[i]) is not None and match(parts,i+1,j+1)
    def selector(path):
        if path.endswith('.parquet.source.json'):
            path = path.removesuffix('.source.json')
        if kind=='pattern' and not path.endswith(('.parquet','.parquet.manifest.json')):return False
        return path.startswith(prefix) and match(path[len(prefix):].split('/'))
    return selector
