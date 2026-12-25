"""Validate a completed pair.sh capture and summarize the six measured cycles."""
import argparse
import json
from pathlib import Path
from statistics import median

from lab import require


def distribution(values):
    return dict(median=round(median(values),4), low=min(values), high=max(values))


def summarize(folder):
    def rows(filename):
        return [json.loads(s) for s in (folder/filename).read_text().splitlines()]

    def trials(samples, cycles=7):
        require(sorted(x["cycle"] for x in samples) == list(range(cycles)), "missing trial")
        require(all(x["errors"] == 0 for x in samples), "failure in recorded samples")
        return {k:distribution([s[k] for s in samples if s["cycle"]])
                for k in ("p50ms","p95ms","p99ms","seconds")}

    scale = rows("scale.jsonl")
    require(len(scale) == 42 and all(len(r["rawMs"]) == r["requests"] == 64 for r in scale),
            "expected 42 x 64 POSTs")
    analysis = {prefix:{mode:trials([x for x in scale if x["mode"]==mode and x["prefix"]==prefix])
                        for mode in ("full","incremental")} for prefix in (0,1024,3840)}
    def pair(n):
        return [analysis[n][m]["p95ms"] for m in ("full","incremental")]
    full,inc = pair(3840)
    a,b = pair(0)
    meets = (inc["median"] <= .8*full["median"] and inc["high"] < full["low"]
             and not (b["median"] > a["median"]*1.2 and b["low"] > a["high"]))
    hot = rows("hot.jsonl")
    burst = {}
    for kind in ("hot","independent"):
        group = [r for r in hot if r["scenario"] == kind]
        burst[kind] = dict(**trials(group, cycles=6), total503=sum(r["retry503"] for r in group),
                           eps=distribution([r["eps"] for r in group if r["cycle"]]))
    soak = rows("soak.jsonl")
    require(soak[-1]["elapsed"] >= 60 and all(x["errors"]==0 for x in soak), "unfinished soak")
    require([x["cycle"] for x in soak]==list(range(len(soak))), "soak record gap")
    sustained = dict(elapsed=soak[-1]["elapsed"],runs=len(soak),
                     commits=sum(r["commits"] for r in soak), errors=sum(r["errors"] for r in soak),
                     retries=sum(r["retry503"] for r in soak),
                     rssKiB=distribution([r["jvmRssKiB"] for r in soak]),
                     cpuPct=distribution([r["jvmCpuPct"] for r in soak]),
                     perRunP95ms=distribution([r["p95ms"] for r in soak]))
    stream, = rows("stream.jsonl")
    require(stream["delivered"]==2560 and stream["errors"]==0 and stream["excessStatus"]==429
            and stream["suffix"]==43, "stream failed")
    return dict(scale=analysis,latencyGate=meets,burst=burst,sustained=sustained,stream=stream)


if __name__ == "__main__":
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("directory",type=Path)
    print(json.dumps(summarize(parser.parse_args().directory), indent=2))
