"""Create the included offline fixture. Optional dependency: openai-agents==0.27.0."""
import json
from agents.tracing import agent_span, generation_span, trace, set_trace_processors

set_trace_processors([])
with trace("Offline rehearsal"):
    with agent_span("Coordinator") as root:
        with agent_span("Reviewer") as child:
            with generation_span(usage={"input_tokens": 31, "output_tokens": 11}) as model:
                pass

for span in (model, child, root):
    print(json.dumps(span.export(), separators=(",", ":")))
