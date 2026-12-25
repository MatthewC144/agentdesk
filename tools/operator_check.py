"""One local browser drill with a real idle SQLite sender and the fixed SDK callbacks."""
import argparse
from contextlib import ExitStack
import json
import os
from pathlib import Path
import signal
import subprocess
import sys
from tempfile import TemporaryDirectory
import time
from unittest.mock import patch

from lab import ROOT, PORT, call, name, require
from sdk_import import normalize


def capture_side():
    import live_trace
    import outbox
    import reconcile
    with TemporaryDirectory() as tmp:
        plan = json.loads((ROOT / "examples/retry-plan.json").read_text())
        run = name("closed")
        _,tree,_ = normalize([],plan)
        call("PUT","/runs/"+run,tree)
        db = Path(tmp)/"callbacks.db"
        print(json.dumps(dict(run=run,db=str(db))),flush=True)
        require(input()=="go","start")
        start=time.perf_counter()
        _,_,closure = live_trace.capture_demo(db,run)
        print(json.dumps(dict(closure=closure,captureMs=round(1000*(time.perf_counter()-start),2))),flush=True)
        require(input()=="verify","verify")
        seal=Path(tmp)/"target.json"
        pin=reconcile.seal(db,seal)
        match=reconcile.compare(seal,pin)
        require(match["valid"] and match["closedCaptures"]==[run],match)

        short = Path(tmp)/"rejected.db"
        with patch.object(outbox,"MAX_REFERENCES",9):
            try:
                live_trace.capture_demo(short,run+"-short")
            except RuntimeError as exc:
                require("OverflowError" in str(exc),str(exc))
            else:
                raise AssertionError("Quota should block callback six")
        delivery=outbox.drain(short)
        require(delivery["delivered"]==5 and delivery["pending"]==delivery["dead"]==0,delivery)
        partial=outbox.capture(short,run+"-short")
        require(partial["status"]=="OPEN" and partial["acceptedReferences"]==9,partial)
        require(call("GET","/runs/"+run+"-short")["cursor"]==7,"unexpected accepted prefix")
        try:
            reconcile.seal(short,Path(tmp)/"unsafe.json")
        except AssertionError as exc:
            require("Open capture" in str(exc),str(exc))
        else:
            raise AssertionError("Unsafe capture sealed")
        print(json.dumps(dict(match=match,quota=partial,partialDelivery=delivery,sealRefused=True)))


def browser_side(sdk):
    from playwright.sync_api import sync_playwright
    with ExitStack() as stack:
        pw = stack.enter_context(sync_playwright())
        browser=pw.chromium.launch(headless=True)
        stack.callback(browser.close)
        page=browser.new_page()
        page.set_default_timeout(12000)
        child=stack.enter_context(subprocess.Popen([sdk,"-B",__file__,"--capture"],text=True,
                                      stdin=subprocess.PIPE,stdout=subprocess.PIPE))
        def stop(proc):
            if proc.poll() is None:
                proc.terminate()
        stack.callback(stop,child)
        info=json.loads(child.stdout.readline())
        page.goto(f"http://127.0.0.1:{PORT}/#{info['run']}",wait_until="domcontentloaded")
        page.wait_for_function("document.querySelector('#stream').textContent.includes('Live')")
        worker=stack.enter_context(subprocess.Popen([sys.executable,"-B","tools/outbox.py","--db",
                       info["db"],"worker"],text=True,stdout=subprocess.PIPE))
        stack.callback(stop,worker)
        require(json.loads(worker.stdout.readline())["worker"]=="started","worker start")
        time.sleep(.15)
        t=time.perf_counter()
        child.stdin.write("go\n")
        child.stdin.flush()
        report=json.loads(child.stdout.readline())
        page.wait_for_function("document.querySelector('#events tr td')?.textContent==='8'")
        report["eventMs"]=round(1000*(time.perf_counter()-t),2)
        page.wait_for_function("""document.querySelector('#coverage').textContent==='3 / 3'
            && document.querySelector('#cursor').textContent==='Snapshot · Cursor 8'""")
        report["summaryMs"]=round(1000*(time.perf_counter()-t),2)
        require(page.inner_text("#usage")=="42" and
                page.inner_text("#unknown")=="Some usage unknown","token coverage")
        worker.send_signal(signal.SIGINT)
        require(worker.wait(timeout=5)==0,"worker stop")
        child.stdin.write("verify\n")
        child.stdin.flush()
        report.update(json.loads(child.stdout.readline()))
        require(child.wait(timeout=8)==0,"capture exit")
        print(json.dumps(report,indent=2))


if __name__=="__main__":
    os.chdir(ROOT)
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--sdk-python",default=sys.executable)
    parser.add_argument("--capture",action="store_true",help=argparse.SUPPRESS)
    args=parser.parse_args()
    if args.capture:
        capture_side()
    else:
        browser_side(args.sdk_python)
