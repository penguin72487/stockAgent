#!/usr/bin/env python3
"""Finite systemd resource sampling, including children that already exited.

Receipts are private. Per-unit counters cover the service hierarchy, so they
must not be added to its individual PID counters or to ancestor cgroups.
"""
import argparse
from collections import Counter
from datetime import datetime,timezone
import hashlib
import json
import os
from pathlib import Path
import resource
import subprocess
import time

PROPERTIES=('Id','InvocationID','ActiveState','SubState','MainPID','ControlGroup',
    'CPUUsageNSec','IOReadBytes','IOWriteBytes','MemoryCurrent','MemoryPeak',
    'ExecMainStartTimestampMonotonic')
LAYOUT_PROPERTIES = (
    'Id', 'LoadState', 'ActiveState', 'SubState', 'FragmentPath', 'WorkingDirectory',
    'RootDirectory', 'StateDirectory', 'CacheDirectory', 'LogsDirectory',
    'RuntimeDirectory', 'ReadWritePaths',
)
UNAVAILABLE=2**64-1
CGROUP_ROOT = Path('/sys/fs/cgroup')
MEMORY_STAT_KEYS = ('anon', 'file', 'kernel', 'inactive_file', 'shmem')


def number(value):
    try:result=int(value)
    except (TypeError,ValueError):return None
    return result if 0<=result<UNAVAILABLE else None


def property_blocks(raw):
    for block in raw.strip().split('\n\n'):
        values=dict(line.split('=',1) for line in block.splitlines() if '=' in line)
        if values.get('Id'):
            yield values


def parse_units(raw):
    result={}
    for values in property_blocks(raw):
        for key in ('CPUUsageNSec','IOReadBytes','IOWriteBytes','MemoryCurrent','MemoryPeak',
                    'MainPID','ExecMainStartTimestampMonotonic'):values[key]=number(values.get(key))
        result[values['Id']]=values
    return result


def parse_cgroup_io(raw):
    """Read v2 block-device counters; unknown or malformed is not zero."""
    result = {}
    for line in raw.splitlines():
        if not line.strip():
            continue
        device, *fields = line.split()
        major, _, minor = device.partition(':')
        if not major.isdecimal() or not minor.isdecimal() or device in result:
            raise ValueError('invalid cgroup block device')
        values = dict(field.split('=', 1) for field in fields)
        read, written = number(values.get('rbytes')), number(values.get('wbytes'))
        if read is None or written is None:
            raise ValueError('unknown cgroup block counters')
        result[device] = {'read_bytes': read, 'write_bytes': written}
    return result


def read_cgroup(path, root=CGROUP_ROOT):
    # Do not substitute parent counters when a service has already exited.
    relative = Path(path or '')
    if not relative.is_absolute() or len(relative.parts) < 2 or '..' in relative.parts:
        return None
    directory = root.joinpath(*relative.parts[1:])
    try:
        before = directory.stat()
        identity = [before.st_dev, before.st_ino]
    except OSError:
        return None
    def read(name):
        try:
            return (directory / name).read_text(encoding='ascii')
        except (OSError, UnicodeError):
            return None
    raw_memory = read('memory.stat')
    values = dict(line.split(None, 1) for line in (raw_memory or '').splitlines() if len(line.split()) == 2)
    memory = {key: number(values.get(key)) for key in MEMORY_STAT_KEYS}
    memory['swap'] = number(read('memory.swap.current'))
    raw_io = read('io.stat')
    try:
        io = parse_cgroup_io(raw_io) if raw_io is not None else None
        after = directory.stat()
    except (ValueError, OSError):
        return None
    if [after.st_dev, after.st_ino] != identity:
        return None
    return {'identity': identity, 'io': io, 'memory': memory}


def cgroup_io_delta(before, after):
    if not before or not after or before['identity'] != after['identity']:
        return None
    old, new = before['io'], after['io']
    if old is None or new is None or not old.keys() <= new.keys():
        return None
    zero = {'read_bytes': 0, 'write_bytes': 0}
    result = {device: {key: value - old.get(device, zero)[key] for key, value in sample.items()}
              for device, sample in new.items()}
    return result if all(value >= 0 for row in result.values() for value in row.values()) else None


def interval(previous,current,window_start_us):
    """Use birth counters only for an invocation proved born in this window."""
    before=previous.get(current['Id']);birth=current.get('ExecMainStartTimestampMonotonic')
    same=before is not None and current.get('InvocationID') and current['InvocationID']==before.get('InvocationID')
    if not same and not (birth is not None and birth>=window_start_us):
        return dict(cpu_ns=None,read_bytes=None,write_bytes=None,io_source=None,
                    io_by_device=None,coverage='unqualified_invocation')
    result={}
    for source,target in [('CPUUsageNSec','cpu_ns'),('IOReadBytes','read_bytes'),('IOWriteBytes','write_bytes')]:
        value=current.get(source);old=before.get(source) if same else 0
        result[target]=value-old if value is not None and old is not None and value>=old else None
    device_io = (cgroup_io_delta(before.get('cgroup_v2'), current.get('cgroup_v2')) if same else None)
    result['io_by_device'] = device_io
    if result['read_bytes'] is not None and result['write_bytes'] is not None:
        result['io_source'] = 'systemd'
    elif device_io is not None:
        # Do not add systemd counters to the same cgroup's kernel counters.
        for key in ('read_bytes', 'write_bytes'):
            result[key] = sum(row[key] for row in device_io.values())
        result['io_source'] = 'cgroup_v2'
    else:
        result['io_source'] = None
    result['coverage']='same_invocation' if same else 'new_invocation_born_in_window'
    return result


def units():
    listed=json.loads(subprocess.check_output(['systemctl','list-units','--all','--type=service','--plain','--no-legend','--output=json'],text=True))
    names=[row['unit'] for row in listed]
    raw=subprocess.check_output(['systemctl','show',*names,'--property='+','.join(PROPERTIES)],text=True)
    values = parse_units(raw)
    for row in values.values():
        row['cgroup_v2'] = read_cgroup(row.get('ControlGroup'))
    return values


def service_layout():
    """Inventory declarations once; a named path is not exclusive ownership."""
    def list_json(command, *args):
        return json.loads(subprocess.check_output(
            ['systemctl', command, *args, '--no-pager', '--no-legend', '--output=json'], text=True,
        ))

    loaded = list_json('list-units', '--all', '--type=service', '--plain')
    names = [row['unit'] for row in loaded]
    services = []
    if names:
        raw = subprocess.check_output(
            ['systemctl', 'show', *names, '--property=' + ','.join(LAYOUT_PROPERTIES)], text=True,
        )
        services = list(property_blocks(raw))
    return {
        'schema_version': 1, 'observed_at_utc': datetime.now(timezone.utc).isoformat(),
        'scope': 'system manager; declared paths may be absent, shared or aliased; no per-service disk charge is inferred',
        'service_states': dict(Counter(f"{row['active']}/{row['sub']}" for row in loaded)),
        'loaded_services': services,
        'unit_files': list_json('list-unit-files', '--type=service'),
        'timers': list_json('list-timers', '--all'),
    }


def write_receipt(path, value):
    path.parent.mkdir(parents=True, exist_ok=True)
    fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o600)
    with os.fdopen(fd, 'w', encoding='utf-8') as stream:
        json.dump(value, stream, indent=2)
        stream.write('\n')


def finish_total(item,elapsed):
    counts=item.pop('known_intervals')
    for key in ('cpu_ns','read_bytes','write_bytes'):
        if not counts[key]:item[key]=None
    item['known_intervals']=counts
    item['invocations_seen']=len(item.pop('invocations')-{None,''})
    item['io_sources'] = sorted(item['io_sources'])
    cpu=item.pop('cpu_ns')
    item['cpu_seconds']=None if cpu is None else cpu/1e9
    item['average_cores']=None if cpu is None else cpu/1e9/elapsed
    return item


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--output',type=Path,required=True);parser.add_argument('--seconds',type=float,default=30.)
    parser.add_argument('--step',type=float,default=1.)
    parser.add_argument('--layout-only', action='store_true',
                        help='collect loaded/installed service and timer declarations once; no performance polling')
    args=parser.parse_args()
    if args.seconds<=0 or args.step<=0:parser.error('positive observation interval required')
    if args.output.exists() or args.output.is_symlink():parser.error('preserve existing sampling receipt; choose a new output')
    if args.layout_only:
        layout = service_layout()
        write_receipt(args.output, layout)
        print(json.dumps({key: len(layout[key]) for key in ('loaded_services', 'unit_files', 'timers')}))
        return
    launched=time.monotonic();cpu=time.process_time();children=resource.getrusage(resource.RUSAGE_CHILDREN)
    code_sha256=hashlib.sha256(Path(__file__).read_bytes()).hexdigest()
    started=datetime.now(timezone.utc).isoformat()
    previous=units();start=time.monotonic();prior_us=int(start*1e6);samples=[];totals={}
    while time.monotonic()-start<args.seconds:
        time.sleep(min(args.step,max(0,args.seconds-(time.monotonic()-start))))
        current=units();now=time.monotonic();rows=[]
        for name,value in current.items():
            delta=interval(previous,value,prior_us)
            row=dict(unit=name,**value,delta=delta);rows.append(row)
            item=totals.setdefault(name,dict(unit=name,cpu_ns=0,read_bytes=0,write_bytes=0,
                peak_observed_memory_bytes=None,invocations=set(),unqualified_intervals=0,missing_io_intervals=0,
                io_sources=set(),io_by_device={},peak_memory_stat_bytes={},
                known_intervals=dict(cpu_ns=0,read_bytes=0,write_bytes=0)))
            item['invocations'].add(value.get('InvocationID'))
            for key in ('cpu_ns','read_bytes','write_bytes'):
                if delta[key] is not None:
                    item[key]+=delta[key];item['known_intervals'][key]+=1
            item['unqualified_intervals']+=delta['cpu_ns'] is None
            item['missing_io_intervals']+=delta['read_bytes'] is None or delta['write_bytes'] is None
            current_memory = value.get('MemoryCurrent')
            if current_memory is not None:
                item['peak_observed_memory_bytes'] = max(item['peak_observed_memory_bytes'] or 0, current_memory)
            if delta['io_source']:
                item['io_sources'].add(delta['io_source'])
            for device, counters in (delta['io_by_device'] or {}).items():
                seen = item['io_by_device'].setdefault(device, dict(read_bytes=0, write_bytes=0))
                for key, amount in counters.items():
                    seen[key] += amount
            for key, amount in (value['cgroup_v2'] or {}).get('memory', {}).items():
                if amount is not None:
                    item['peak_memory_stat_bytes'][key] = max(amount, item['peak_memory_stat_bytes'].get(key, 0))
        samples.append(dict(monotonic=now,units=rows));previous=current;prior_us=int(now*1e6)
    elapsed=time.monotonic()-start
    for item in totals.values():finish_total(item,elapsed)
    self_cpu=time.process_time()-cpu;after=resource.getrusage(resource.RUSAGE_CHILDREN)
    child_cpu=after.ru_utime+after.ru_stime-children.ru_utime-children.ru_stime
    result=dict(schema_version=2,code_sha256=code_sha256,
        started_at_utc=started,finished_at_utc=datetime.now(timezone.utc).isoformat(),wall_seconds=elapsed,
        sampler_wall_seconds=time.monotonic()-launched,sampler_cpu_seconds=self_cpu+child_cpu,
        sampler_self_cpu_seconds=self_cpu,sampler_children_cpu_seconds=child_cpu,
        logical_cpus=os.cpu_count(),samples=samples,
        units=sorted(totals.values(),key=lambda row:row['cpu_seconds'] or 0,reverse=True),
        scope='systemd or same-invocation cgroup v2 counters; block I/O is guest device accounting, not directory growth or Windows file I/O; memory stat peaks may occur at different samples; do not add overlapping units/PIDs/containers/Windows totals; invocations entirely between polls can be missed')
    write_receipt(args.output, result)
    print(json.dumps({k:result[k] for k in ('started_at_utc','finished_at_utc','wall_seconds','sampler_cpu_seconds')}))
    for row in result['units'][:12]:print(json.dumps(row))


if __name__=='__main__':main()
