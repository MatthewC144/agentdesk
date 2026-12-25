"""Serialize a synthetic retry with openai-agents==0.27.0. No exporter or model."""
import json
from pathlib import Path
from agents.tracing import agent_span, generation_span, set_trace_processors, trace

set_trace_processors([])
plan = json.loads((Path(__file__).resolve().parents[1] / "examples/retry-plan.json").read_text())
root, first, retry = [item["spanId"] for item in plan["spans"]]
with trace("Offline retry", trace_id=plan["traceId"]):
    with agent_span("Lead", span_id=root) as agent:
        with generation_span(span_id=first) as failure:
            failure.set_error({"message": "Synthetic failure", "data": None})
        with generation_span(span_id=retry, usage={"input_tokens": 31, "output_tokens": 11}) as success:
            pass

for span in (agent, success, failure):
    print(json.dumps(span.export(), separators=(",", ":")))
