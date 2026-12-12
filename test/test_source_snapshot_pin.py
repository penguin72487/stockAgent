import json
import socket
import threading

from test_finmind_date_events import daemon
from stockagent.live.source_event_index import SourceFrame


def test_actor_keeps_barrier_generation_until_the_reader_pins_its_transaction(tmp_path,daemon):
    channel=socket.socket(socket.AF_UNIX,socket.SOCK_STREAM);channel.settimeout(5);channel.connect(str(daemon))
    channel.sendall(json.dumps({'op':'snapshot','root':str(tmp_path)}).encode()+b'\n')
    raw=b''
    while not raw.endswith(b'\n'):raw+=channel.recv(65536)
    reply=json.loads(raw);assert 'database' in reply
    started=threading.Event();finished=threading.Event();errors=[]
    def subscriber():
        started.set()
        try:SourceFrame.request(tmp_path,daemon,{'op':'subscribe','owner':'aux:finmind:sponsor:receipts','changes':{},'base':None})
        except BaseException as error:errors.append(error)
        finally:finished.set()
    worker=threading.Thread(target=subscriber);worker.start();assert started.wait(5)
    try:
        assert not finished.wait(.05)
        with SourceFrame(reply['database'],epoch=reply['epoch']) as frame:
            assert frame.head['sequence']==reply['sequence']
            channel.sendall(json.dumps({'pinned':reply['sequence'],'epoch':reply['epoch']}).encode()+b'\n')
            assert json.loads(channel.recv(65536))=={'pinned':True}
            assert finished.wait(5) and not errors
            # The queued subscription invalidates the latest database head,
            # while the pinned transaction remains this qualified generation.
            assert 'aux:finmind:sponsor:receipts' not in frame.head.get('auxiliary_owners',[])
            assert len(frame.selected)>0
        with SourceFrame.live(tmp_path,daemon) as frame:
            assert frame.scope_info('aux:finmind:sponsor:receipts')['members'][1]==0
    finally:channel.close();worker.join(5)
