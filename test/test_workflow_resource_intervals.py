from scripts.sample_workflow_resources import finish_total,interval,number,parse_units


def row(invocation='a',cpu=100,birth=10,read=20,write=30):
    return dict(Id='test.service',InvocationID=invocation,CPUUsageNSec=cpu,
        ExecMainStartTimestampMonotonic=birth,IOReadBytes=read,IOWriteBytes=write)


def test_same_invocation_counts_children_after_main_process_has_exited():
    before=row(cpu=100);after=row(cpu=350);after['MainPID']=0;after['ActiveState']='inactive'
    assert interval({'test.service':before},after,100)['cpu_ns']==250


def test_new_invocation_only_counts_its_lifetime_when_birth_is_in_interval():
    before=row();after=row(invocation='b',birth=150,cpu=55)
    assert interval({'test.service':before},after,100)['cpu_ns']==55
    assert interval({'test.service':before},after,200)['cpu_ns'] is None


def test_missing_and_reset_counters_are_not_zero_or_negative_measurements():
    assert number(str(2**64-1)) is None and number('[not set]') is None
    result=interval({'test.service':row(cpu=500)},row(cpu=100,read=None),100)
    assert result['cpu_ns'] is None and result['read_bytes'] is None


def test_parser_keeps_inactive_memory_missing():
    result=parse_units('Id=a.service\nCPUUsageNSec=100\nMemoryCurrent=[not set]\n\nId=b.service\nCPUUsageNSec=250\n')
    assert result['a.service']['MemoryCurrent'] is None and result['b.service']['CPUUsageNSec']==250


def test_missing_counter_summary_is_not_reported_as_measured_zero():
    def item(count):return dict(cpu_ns=0,read_bytes=0,write_bytes=0,invocations={'a'},
        known_intervals=dict(cpu_ns=count,read_bytes=0,write_bytes=count))
    actual=finish_total(item(1),10)
    assert actual['cpu_seconds']==0 and actual['average_cores']==0
    assert actual['read_bytes'] is None and actual['write_bytes']==0
    unknown=finish_total(item(0),10)
    assert unknown['cpu_seconds'] is None and unknown['average_cores'] is None
