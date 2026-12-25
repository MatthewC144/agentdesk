"""Fail the last notification and the broker on disposable loopback instances."""
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack, closing, contextmanager
import os
import socket
import threading
import time

from cluster_check import Client, check, emit
from lab import ROOT, name, plan, require
from notification_bench import clock, make_events, metrics, read_live, start, wait_until
from recovery import docker
from vault import blank


@contextmanager
def broker():
    # Explicit port keeps the listener endpoint stable over stop / start.
    with socket.socket() as s:
        s.bind(("127.0.0.1",0))
        port = str(s.getsockname()[1])
    cid = docker("run","-d","-p",f"127.0.0.1:{port}:6379","redis:7-alpine",
                 "redis-server","--save","","--appendonly","no")
    try:
        yield cid,port
    finally:
        docker("rm","-fv",cid)


def final_batch(reader, writer, mode, reason, crash=None):
    node,client = reader
    path = "/runs/"+name("gap")
    writer.close()
    client.close()
    writer.send("PUT",path,plan("root"))
    rows = make_events(8)
    writer.send("POST",path+"/events",rows[:5])
    require(list(client.stream(path))==list(enumerate(rows[:5],1)),path)
    # Only the last batch is missing from the consumer's committed cursor.
    gate = threading.Barrier(2)
    seen = []
    def consume(cursor,row,at):
        require(row==rows[cursor-1],row)
        seen.append(at)
    with ThreadPoolExecutor(1) as pool:
        job = pool.submit(read_live,node.port,path,3,gate,consume,5)
        gate.wait(timeout=8)
        before = metrics(client)
        t = clock()
        state = writer.send("POST",path+"/events",rows[5:])
        require(state["cursor"]==8,state)
        if crash:
            crash.stop(crash=True)
        require(job.result()==8 and len(seen)==3,seen)
    client.close()
    after = metrics(client)
    require(after["received"] == before["received"],"unexpected notification during loss")
    require(seen[-1]-t < 2.5, "missed fallback deadline")
    check(client,path)
    require(list(client.stream(path,after=5))==list(enumerate(rows[5:],6)),path)
    # ACK loss can cause a retry after recovery. Verify the journal stays put.
    require(client.send("POST",path+"/events",rows[5:])==state,"retry changed state")
    require(list(client.stream(path))==list(enumerate(rows,1)),"journal divergence")
    emit("missing-tail",mode=mode,reason=reason,hints=0,received=3,after=5,through=8,
         recoveryMs=round((seen[-1]-t)*1000,2),timeoutMs=2500,retryUnchanged=True)


def slow_reader(pair,mode):
    (_,writer),(node,reader) = pair
    path = "/runs/"+name("slow")
    writer.close()
    reader.close()
    writer.send("PUT",path,plan("root"))
    rows = make_events(192)
    gate = threading.Barrier(3)
    def consume(slow):
        marks = []
        def accept(n,row,at):
            require(row==rows[n-1],row)
            if n==1 and slow:
                time.sleep(1.4)
            marks.append(clock())
        require(read_live(node.port,path,3,gate,accept)==len(rows),path)
        return marks[-1]
    with ThreadPoolExecutor(2) as pool:
        fast = pool.submit(consume,False)
        slow = pool.submit(consume,True)
        gate.wait(timeout=8)
        t = clock()
        for index in range(0,len(rows),64):
            writer.send("POST",path+"/events",rows[index:index+64])
        a,b = fast.result(),slow.result()
        require(a < b, "fast reader stalled")
    reader.close()
    wait_until(lambda: metrics(reader)["trackedRuns"]==0)
    emit("delayed-client",mode=mode,framesPerReader=len(rows),fastMs=round(1000*(a-t),2),
         delayedMs=round(1000*(b-t),2),retainedLanes=0)


def drill(mode):
    with ExitStack() as stack:
        db = stack.enter_context(blank())
        cid,port = stack.enter_context(broker()) if mode=="redis" else (None,"6379")
        reader = start(stack,db,mode,port)
        writer = start(stack,db,mode,port)
        slow_reader((writer,reader),mode)
        # A deliberately silent writer models the exact commit/publish gap, without
        # depending on the race between SIGKILL and a JVM's async publication.
        silent,client = start(stack,db,"poll",port)
        final_batch(reader,client,mode,"silent writer killed after ACK",silent)
        if cid:
            docker("stop","-t","1",cid)
            reader[1].close()
            wait_until(lambda: not metrics(reader[1])["ready"])
            final_batch(reader,writer[1],mode,"Redis stopped")
            before = metrics(reader[1])["received"]
            docker("start",cid)
            wait_until(lambda: metrics(reader[1])["ready"])
            recovered = False
            for i in range(3):
                path = "/runs/"+name("reconnected")
                writer[1].close()
                writer[1].send("PUT",path,plan("root"))
                writer[1].send("POST",path+"/events",make_events(4))
                time.sleep(.7)
                if metrics(reader[1])["received"]>before:
                    recovered = True
                    break
            require(recovered,"Redis did not resume")
            emit("broker-restarted",attempts=i+1,observedNewHint=True)
        else:
            # Disconnect only LISTEN sessions on this test cluster.
            reader[1].close()
            old = metrics(reader[1])
            killed = db.sql("SELECT pg_terminate_backend(pid) FROM pg_stat_activity "
                            "WHERE state='idle' AND lower(query) LIKE 'listen %'")
            require("t" in killed,killed)
            wait_until(lambda: metrics(reader[1])["failures"]>old["failures"])
            wait_until(lambda: metrics(reader[1])["ready"])
            path = "/runs/"+name("reconnected")
            writer[1].close()
            writer[1].send("PUT",path,plan("root"))
            writer[1].send("POST",path+"/events",make_events(4))
            wait_until(lambda: metrics(reader[1])["received"]>old["received"])
            emit("listen-reconnected",observedNewHint=True)


if __name__=="__main__":
    os.chdir(ROOT)
    for mode in ("pg","redis"):
        drill(mode)
