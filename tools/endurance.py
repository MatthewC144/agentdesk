"""Close each bounded run, verify the entire stream, then start a new run every two seconds."""
import argparse
import time
import load
from lab import call, require

def main():
    cli = argparse.ArgumentParser()
    cli.add_argument("--seconds", type=int, default=600)
    cli.add_argument("--pid", type=int, required=True)
    args = cli.parse_args()
    start = time.monotonic()
    total = 0
    cycles = 0
    while time.monotonic() - start < args.seconds:
        tick = time.monotonic()
        sample = load.concurrent(4, True, 32)
        total += sample["commits"]
        cycles += 1
        audit = call("GET","/ops/audit")
        require(audit["errors"] == audit["invalid"] == 0, audit)
        load.emit(**sample, cycle=cycles, elapsed=time.monotonic()-start, checked=audit["checked"],
                  **load.resources(args.pid))
        time.sleep(max(0, 2-(time.monotonic()-tick)))
    require(cycles > 0 and (not audit["enabled"] or audit["checked"] > 0), "no work")
    load.emit(scenario="complete", cycles=cycles, elapsed=time.monotonic()-start, commits=total)

if __name__ == "__main__":
    main()
