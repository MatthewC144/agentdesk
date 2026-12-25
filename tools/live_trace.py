"""Capture six SDK callbacks locally. With --db, add --drain to send them now."""
import argparse
import json
import sqlite3
from pathlib import Path

from agents.tracing import agent_span, generation_span, set_trace_processors, trace
from agents.tracing.processor_interface import TracingProcessor

from lab import ROOT, call, name, require
import outbox
from sdk_import import normalize
from sdk_report import report


class LocalTrace(TracingProcessor):
    def __init__(self, plan, db, run):
        self.plan = plan
        self.db = db
        self.run = run
        self.receipts = []
        self.started = self.ended = False
        self.error = None
        outbox.open_capture(db, run, plan)

    def on_trace_start(self, trace):
        if self.started or trace.trace_id != self.plan["traceId"]:
            self.error = "unexpected trace start"
        self.started = True

    def on_trace_end(self, trace):
        if not self.started or self.ended or trace.trace_id != self.plan["traceId"]:
            self.error = "unexpected trace end"
        self.ended = True

    def finish(self):
        # SDK processors can swallow callback errors. Check outside the SDK.
        if self.error or not self.ended:
            raise RuntimeError(f"Capture remains OPEN ({self.error or 'missing trace end'}). "
                               "Stop and preserve the source before recovery.")
        return outbox.close_capture(self.db, self.run)

    def on_span_start(self, span):
        self.publish(span, False)

    def on_span_end(self, span):
        self.publish(span, True)

    def publish(self, span, ended):
        if self.error:
            return
        try:
            require(self.started and not self.ended, "Span outside trace")
            self._accept(span, ended)
        except Exception as exc:
            self.error = type(exc).__name__

    def _accept(self, span, ended):
        row = span.export()
        require(ended == (row["ended_at"] is not None), "Wrong callback phase")
        data = row["span_data"]
        row["span_data"] = {"type": data["type"], "usage": data.get("usage") if ended else None}
        row["error"] = {} if row["error"] is not None else None
        _, tree, events = normalize([json.dumps(row)], self.plan)
        batch = outbox.enqueue(self.db, self.run, tree, events, callback=True)
        self.receipts.append(dict(callback="end" if ended else "start", id=batch,
                                  task=events[0]["taskId"], attempt=events[0]["attempt"]))

    def force_flush(self):
        pass

    def shutdown(self):
        pass


def capture_demo(db, run):
    plan = json.loads((ROOT / "examples/retry-plan.json").read_text())
    sink = LocalTrace(plan, db, run)
    set_trace_processors([sink])
    root, first, retry = [s["spanId"] for s in plan["spans"]]
    with trace("Local rehearsal", trace_id=plan["traceId"]):
        with agent_span("Lead", span_id=root):
            with generation_span(span_id=first) as failed:
                failed.set_error({"message": "simulated failure", "data": None})
            with generation_span(span_id=retry, usage={"input_tokens": 31, "output_tokens": 11}):
                pass
    return plan, sink.receipts, sink.finish()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--db", type=Path, help="Capture offline to this private SQLite file")
    parser.add_argument("--run", default=name("live"))
    parser.add_argument("--drain", action="store_true", help="Send due batches in the database")
    args = parser.parse_args()
    db = args.db or outbox.DEFAULT_DB
    try:
        plan, receipts, closure = capture_demo(db, args.run)
    except (ValueError, RuntimeError, AssertionError, OSError, OverflowError, sqlite3.Error) as error:
        parser.error(str(error))
    output = dict(run=args.run, db=str(db), receipts=receipts, capture=closure, captured=outbox.stats(db))
    if args.db is None or args.drain:
        output["delivery"] = result = outbox.drain(db)
        if result["dead"] or result["pending"]:
            print(json.dumps(output, indent=2))
            raise SystemExit(1)
        path = "/runs/" + args.run
        state = call("GET", path)
        require(state["complete"] and state["cursor"] == 8 and state["hasUnknownUsage"]
                and state["observedTokens"] == 42 and state == call("POST", path + "/replay"), state)
        output["result"] = report(state, plan)
    print(json.dumps(output, indent=2))


if __name__ == "__main__":
    main()
