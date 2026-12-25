"""Recalculate the table directly from benchmark trials."""
import json
import statistics as st
import sys

rows = [json.loads(line) for line in open(sys.argv[1]) if line.strip()]
for batch in (1,16):
    selected = [r for r in rows if not r["warmup"] and r["batch"] == batch]
    assert sorted(r["cycle"] for r in selected) == list(range(1,7))
    assert all(r["errors"]==0 and r["events"]==384 and len(r["rawRequestMs"])==384//batch for r in selected)
    print("events/POST",batch)
    for field in ("eventsPerSecond","p95RequestMs","seconds"):
        values = [r[field] for r in selected]
        print(field, "median",round(st.median(values),6), "range", min(values), max(values))
