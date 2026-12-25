"""Run two controllers with different projection strategies on the same database."""
import argparse
import os
import random
import lab
from lab import call, frames, require, attempt
from load import history, create, scale, verify


def select(port):
    if getattr(lab.LOCAL, "conn", None):
        lab.LOCAL.conn.close()
        del lab.LOCAL.conn
    lab.PORT = port


def differential(ports):
    for seed in (7, 48, 91):
        rows = [e for t in ("root","worker") for a in range(1,17) for e in
                attempt(t, a, a+1, "SUCCEEDED" if a == 16 else "FAILED")]
        rows[1].update(kind="USAGE_UNKNOWN",tokens=0)
        rows[4].update(kind="USAGE_ZERO",tokens=0)
        random.Random(seed).shuffle(rows)
        paths = [create("diff",("root","worker")) for _ in ports]
        for n in range(0,len(rows),4):
            part = rows[n:n+4]
            states = []
            for port,path in zip(ports,paths):
                select(port)
                state = call("POST",path+"/events",part+[part[0],rows[0]])
                require(state == call("GET",path), "GET")
                for bad in (dict(part[0],eventId="alias"),dict(part[0],taskId="other")):
                    call("POST",path+"/events",[bad],409)
                require(state == call("POST",path+"/events",[part[-1]]), "retry")
                require(list(frames(path)) == list(enumerate(rows[:n+4],1)), "prefix")
                states.append(dict(state,runId="neutral"))
            require(states[0] == states[1] and states[0]["cursor"] == n+4, "batch divergence")
        for port,path in zip(ports,paths):
            select(port)
            state = verify(path,rows)
            require(state["hasUnknownUsage"] and state["complete"],state)
    print("PASS  72 paired out-of-order prefixes, GET, duplicate/ID/slot conflicts, ordered SSE and replay")
    rows = list(history())
    for port in ports:
        select(port)
        for tasks, total in [(("root",),4096),(("root","child"),4098)]:
            path = create("capacity",tasks)
            state = call("POST", path+"/events", rows[255::256])
            require(state["cursor"] == 16 and state["minimumEventsToComplete"] == total
                    and state["capacityExceeded"] == (total>4096),state["cursor"])
            require(state == call("POST",path+"/replay"),"capacity replay")
        path = create("limit",("root","child"))
        for start in range(0,4096,128):
            state = call("POST",path+"/events",rows[start:start+128])
        require(state["cursor"]==4096 and state == call("POST",path+"/events",[rows[0]]),"at limit")
        call("POST",path+"/events",[attempt("child",1,1)[0]],409)
        verify(path,rows)
    print("PASS  16 sparse receipts need 4096 or 4098 rows. Limit accepts duplicates and rejects a new event")
    path = create("switch")
    for n, port in enumerate([ports[1],ports[0],ports[1],ports[1]]):
        select(port)
        state = call("POST",path+"/events",rows[16*n:16*(n+1)])
    require(verify(path,rows[:64])==state,"mixed writers")
    print("PASS  incremental / full / incremental on one run and replay")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("scenario", choices=["differential","scale"])
    args = parser.parse_args()
    ports = (lab.PORT, int(os.environ.get("AD_ALT_PORT", "8718")))
    require(ports[0]!=ports[1], "need separate ports")
    if args.scenario == "differential":
        differential(ports)
    else:
        for cycle in range(7):
            for base in (0,1024,3840):
                for i in ((0,1) if cycle%2 == 0 else (1,0)):
                    select(ports[i])
                    scale(("full","incremental")[i],cycle,base)
