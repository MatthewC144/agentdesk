"""Demonstrate a missing retry or export a trusted plan for local verification."""
import argparse
import json
from pathlib import Path
import time
from lab import LOCAL, ROOT, PORT, name, call, require
from sdk_import import canonical_mapping, normalize, unique_fields
from sdk_report import report

EXAMPLES = ROOT / "examples"


def read_plan(path):
    return json.loads(path.read_text(), object_pairs_hook=unique_fields)


def walkthrough(pause):
    run = name("retry")
    path = "/runs/" + run
    plan = read_plan(EXAMPLES / "retry-plan.json")
    require(canonical_mapping(plan) == (ROOT/"src/main/resources/static/retry.canonical.json").read_bytes(),
            "The bundled console plan differs from the SDK fixture")
    lead, second, first = (EXAMPLES / "retry.jsonl").read_text().splitlines()
    _, tree, initial = normalize([lead,first], plan)
    _, _, retry = normalize([second], plan)
    call("PUT",path,tree)
    require(call("GET",path+"/plan")["sourceDigest"] == tree["sourceDigest"],"Source digest mismatch")
    print(f"Open http://127.0.0.1:{PORT}/#{run}",flush=True)
    for batch, count, expected, tokens in [(initial,5,2,0),(retry,8,3,42),(retry,8,3,42)]:
        state = call("POST",path+"/events",batch)
        result = report(state,plan)
        covered = result["mappedCoverage"]["finished"]
        last = next(t for t in state["tasks"] if t["taskId"]=="answer")
        require(state["cursor"]==count and covered==expected and state["observedTokens"]==tokens and
                state["hasUnknownUsage"] and state["complete"] and
                last["status"]==("FAILED" if count==5 else "SUCCEEDED"),result)
        print(f"Cursor {count}   gap-free   mapped {covered}/3   answer {last['status']}   "
              f"observed {tokens} tokens + unknown",flush=True)
        if count==5 and pause:
            LOCAL.conn.close()
            time.sleep(pause)
    require(call("POST",path+"/replay")==state,"replay mismatch")
    print("Duplicate unchanged. Replay matched. Run python3 -B tools/restore_check.py for the isolated backup drill.")


if __name__=="__main__":
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--pause",type=float,default=8,help="Seconds to inspect the first failed attempt")
    parser.add_argument("--export", type=Path,metavar="PLAN",help="Write canonical mapping to a new --output file only")
    parser.add_argument("--output",type=Path)
    args=parser.parse_args()
    if bool(args.export)!=bool(args.output) or not 0<=args.pause<=300:
        parser.error("Pass --export and --output together. Pause must be within 0–300s.")
    if args.export:
        data=canonical_mapping(read_plan(args.export))
        with args.output.open("xb") as f:
            f.write(data)
    else:
        walkthrough(args.pause)
