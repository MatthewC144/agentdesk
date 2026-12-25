"""Run the Agents SDK offline with SDK-generated IDs. Optionally deliver to local AgentDesk."""
import argparse
import json
from pathlib import Path
from unittest.mock import patch

import agents
from agents.tracing import generation_span, set_trace_processors
from agents.tracing.processor_interface import TracingProcessor
from openai.types.responses import ResponseOutputMessage, ResponseOutputText

from lab import call, frames, name, require
import outbox
from sdk_import import normalize
from sdk_report import report


class OfflineModel(agents.Model):
    async def get_response(self, *args, **kwargs):
        with generation_span(model="offline", usage={"input_tokens": 5, "output_tokens": 2}):
            text = ResponseOutputText(type="output_text", text="local response", annotations=[])
            message = ResponseOutputMessage(id="msg_offline", type="message", role="assistant",
                                            content=[text], status="completed")
            return agents.ModelResponse(output=[message], response_id=None,
                                        usage=agents.Usage(input_tokens=5, output_tokens=2, total_tokens=7))

    def stream_response(self, *args, **kwargs):
        raise NotImplementedError


class Collector(TracingProcessor):
    def __init__(self):
        self.rows = []
        self.started = []
        self.trace = None
        self.finished = None

    def on_trace_start(self, trace):
        self.trace = trace.trace_id

    def on_trace_end(self, trace):
        self.finished = trace.trace_id

    def on_span_start(self, span):
        self.started.append(span.span_id)

    def on_span_end(self, span):
        row = span.export()
        data = row["span_data"]
        row["span_data"] = {"type": data["type"], "usage": data.get("usage")}
        row["error"] = None if row["error"] is None else {}
        self.rows.append(json.dumps(row))

    def force_flush(self):
        pass

    def shutdown(self):
        pass


def run_check(db=None, run=None):
    collector = Collector()
    set_trace_processors([collector])
    with patch("socket.socket.connect", side_effect=AssertionError("Unexpected network")) as connect:
        result = agents.Runner.run_sync(agents.Agent(name="Lead", model=OfflineModel()), "local prompt")
        connect.assert_not_called()
    require(result.final_output == "local response", "Unexpected model result")
    trace, tree, events = normalize(collector.rows)
    require(trace == collector.trace == collector.finished, "Trace mismatch")
    require(len(collector.started) == len(set(collector.started)) == len(collector.rows) == 4,
            "Expected task, agent, turn and generation")
    expected = dict(zip(collector.started, [None, *collector.started[:-1]]))
    require({t["taskId"]: t["parentId"] for t in tree["tasks"]} == expected,
            "Unexpected Runner tree")
    require(len(events) == 9 and sum(e["tokens"] for e in events) == 7, "Unexpected events")
    output = dict(sdk=agents.__version__, traceId=trace, tree=tree, events=events, mappedCoverage=None,
                  mapping="inferred", capture="UNVERIFIED")
    if db is not None:
        run = run or name("runner")
        outbox.enqueue(db, run, tree, events)
        output["delivery"] = delivery = outbox.drain(db)
        require(not delivery["pending"] and not delivery["dead"], delivery)
        path = "/runs/" + run
        state = call("GET", path)
        require(state == call("POST", path + "/replay") and state["cursor"] == 9
                and state["complete"] and state["observedTokens"] == 7 and not state["hasUnknownUsage"],
                "Unexpected service state")
        require(list(frames(path)) == list(enumerate(events, 1)), "Journal differs from export")
        output["result"] = report(state, None)
    return output


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--deliver", action="store_true", help="Drain this queue to loopback")
    parser.add_argument("--db", type=Path)
    parser.add_argument("--run")
    args = parser.parse_args()
    if args.deliver != bool(args.db) or args.run and not args.deliver:
        parser.error("Use --deliver --db FILE together for HTTP. --run requires delivery.")
    print(json.dumps(run_check(args.db, args.run), indent=2))
