"""Stream the whole proposal archive and verify an approved repair's preimage.

This is read-only: syntax, bounded-memory decoding, source generation, and a
cryptographic proof that every original byte outside the declared damaged
prefix survived. It does not certify missing original order metadata or fills.
"""
from __future__ import annotations

import argparse
import base64
from datetime import datetime
import hashlib
import json
import math
from pathlib import Path
import time

from downloader.artifact_io import atomic_write_json

try:
    import msgspec
except ImportError:
    msgspec=None


def original_window_chunk(body: bytes, offset: int, *, original_size: int,
                          patch_offset: int, original_prefix: bytes) -> bytes:
    """Reconstitute only the original extent, even across chunk boundaries."""
    if offset>=original_size:return b""
    body=body[:original_size-offset]
    lo=max(offset,patch_offset);hi=min(offset+len(body),patch_offset+len(original_prefix))
    if lo>=hi:return body
    return body[:lo-offset]+original_prefix[lo-patch_offset:hi-patch_offset]+body[hi-offset:]


def audit_archive(source: Path, *, repair_plan: dict, expected_original_sha256: str,
                  output: Path, chunk_bytes: int=64*1024**2) -> dict:
    source=Path(source).resolve(strict=True)
    if source.name!="signals.jsonl" or str(source.parent)!=repair_plan["root"]:
        raise ValueError("archive source differs from approved repair")
    if len(expected_original_sha256)!=64 or chunk_bytes<=0:
        raise ValueError("invalid original SHA or chunk size")
    def signature():
        s=source.stat();return [s.st_dev,s.st_ino,s.st_size,s.st_mtime_ns,s.st_ctime_ns]
    before=signature();old_size=repair_plan["source_generation"][2]
    original=base64.b64decode(repair_plan["original_line_base64"],validate=True)[:repair_plan["prefix_size"]]
    after_sha=hashlib.sha256();before_sha=hashlib.sha256();read_bytes=rows=offset=0
    bad=[];bad_count=nonfinite=unknown_weights=0;pending=b"";started=time.monotonic();last_progress=-1
    decoder=None
    if msgspec is not None:
        schema=msgspec.defstruct("ArchiveSyntaxAudit",[(name,object,None) for name in
            ("session_date","signal_id","symbol","target_weight")])
        decoder=msgspec.json.Decoder(schema)
    with source.open("rb",buffering=max(8192,chunk_bytes)) as stream:
        while read_bytes<before[2]:
            body=stream.read(min(chunk_bytes,before[2]-read_bytes))
            if not body:raise OSError("archive truncated during full audit")
            after_sha.update(body)
            before_sha.update(original_window_chunk(body,read_bytes,original_size=old_size,
                patch_offset=repair_plan["offset"],original_prefix=original))
            read_bytes+=len(body)
            lines=(pending+body).split(b"\n");pending=lines.pop()
            for line in lines:
                try:
                    if decoder is None:
                        row=json.loads(line)
                        if not isinstance(row,dict):raise ValueError("archive row is not an object")
                        weight=row.get("target_weight")
                    else:
                        try:row=decoder.decode(line);weight=row.target_weight
                        except ValueError:
                            row=json.loads(line)
                            if not isinstance(row,dict):raise ValueError("archive row is not an object")
                            weight=row.get("target_weight")
                    if weight is None:unknown_weights+=1
                    elif type(weight) not in (int,float) or not math.isfinite(weight):nonfinite+=1
                except (ValueError,TypeError,OverflowError) as exc:
                    bad_count+=1
                    if len(bad)<100:bad.append({"offset":offset,"bytes":len(line)+1,"error":type(exc).__name__,
                        "sha256":hashlib.sha256(line).hexdigest()})
                rows+=1;offset+=len(line)+1
            if read_bytes//(2*1024**3)!=last_progress:
                last_progress=read_bytes//(2*1024**3)
                elapsed=time.monotonic()-started
                progress={"status":"running","read_bytes":read_bytes,"total_bytes":before[2],"rows":rows,
                    "malformed_records":bad_count,"seconds":elapsed,
                    "estimated_remaining_seconds":(before[2]-read_bytes)/(read_bytes/elapsed) if elapsed else None}
                atomic_write_json(output.with_suffix('.progress.json'),progress)
                print(json.dumps(progress),flush=True)
    if pending:
        bad_count+=1;bad.append({"offset":offset,"bytes":len(pending),"error":"unterminated_record"})
    if before!=signature():raise OSError("archive generation changed during full audit")
    preimage=before_sha.hexdigest()
    result={"contract":"full_signal_archive_syntax_and_original_byte_preservation_v1",
        "status":"passed" if bad_count==0 and nonfinite==0 and preimage==expected_original_sha256 else "failed",
        "source":str(source),"source_generation":before,"audited_bytes":read_bytes,"audited_records":rows,
        "archive_sha256":after_sha.hexdigest(),"reconstituted_original_sha256":preimage,
        "expected_original_sha256":expected_original_sha256,
        "original_bytes_outside_approved_prefix_unchanged":preimage==expected_original_sha256,
        "malformed_records":bad_count,"malformed_record_examples":bad,
        "nonfinite_or_invalid_target_weights":nonfinite,"unknown_target_weights":unknown_weights,
        "source_target_completeness_not_asserted_by_syntax_audit":True,"original_execution_fields_complete":False,
        "read_only":True,"broker_orders":False,"seconds":time.monotonic()-started,
        "completed_at":datetime.now().astimezone().isoformat()}
    atomic_write_json(output,result,durable=True)
    return result


def main(argv=None):
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--repair-plan',type=Path,required=True)
    parser.add_argument('--expected-original-sha256',required=True)
    parser.add_argument('--output',type=Path,required=True)
    args=parser.parse_args(argv)
    plan=json.loads(args.repair_plan.read_bytes())
    result=audit_archive(Path(plan['root'])/'signals.jsonl',repair_plan=plan,
        expected_original_sha256=args.expected_original_sha256,output=args.output)
    print(json.dumps(result),flush=True)
    return 0 if result['status']=='passed' else 1


if __name__=='__main__':raise SystemExit(main())
