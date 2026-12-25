# Reconcile an incomplete SDK trace

Run these commands from the project root. Python 3.10 or later can read the fixtures without an SDK install. Start AgentDesk before the HTTP checks. Set `AD_PORT` if the server uses another port.

```sh
python3 -B tools/sdk_check.py --offline
python3 -B tools/sdk_check.py
python3 -B tools/sdk_import.py examples/retry.jsonl --plan examples/retry-plan.json --run review
```

Look for `answer` in the JSON report. Attempt 2 succeeded with 42 observed tokens. Attempt 1 failed and reported no usage. The run has a complete history and `hasUnknownUsage=true`. The observed total excludes any unreported usage. These synthetic counts cannot verify a bill.

## Identify a missing retry

Use a fresh run with [retry-plan.json](../examples/retry-plan.json). In this fixture, line 1 ends the lead task, line 2 records a successful retry, and line 3 records the original failure. Import lines 1 and 3 before line 2.

```sh
work=$(mktemp -d)
sed -n '1p;3p' examples/retry.jsonl > "$work/first.jsonl"
sed -n '2p' examples/retry.jsonl > "$work/late.jsonl"
for batch in first late late; do
  python3 -B tools/sdk_import.py "$work/$batch.jsonl" --plan examples/retry-plan.json --run missing-retry
done
```

| Journal cursor | Recorded history complete | Finished mapped attempts | Latest answer | Observed tokens |
| --- | --- | --- | --- | --- |
| 5 | Yes | 2 of 3 | Failed, retry unseen | 0, usage unknown |
| 8 | Yes | 3 of 3 | Succeeded on retry | 42, first attempt unknown |
| 8 after duplicate | Yes | 3 of 3 | Succeeded on retry | 42, first attempt unknown |

`historyComplete` mirrors the service's `snapshot.complete`. It checks gaps through the highest observed attempt for each declared task. A recorded failure can have a complete history. `mappedCoverage.incomplete` lists attempts missing any required SDK event, including later attempts the service has never seen. An explicit unknown usage event satisfies that event requirement. Check each attempt's `outcome`, `usage` and `tokens` separately. Neither the journal nor the plan proves every callback was captured. Check the [local outbox](outbox.md) for that evidence.

## Freeze the mapping before import

Use [retry-plan.json](../examples/retry-plan.json) as the template. Record the trace ID and the task tree independently of the export. For each span, record its ID, parent span ID, type, task, and attempt at dispatch. Keep the same plan file and run ID across imports. The default run ID is the trace ID.

Use one root and up to 32 tasks. Map each task to one or more spans of the same type, with consecutive attempts starting at 1 through at most 16. The importer checks the parent span against the task tree. The export can omit the parent if the plan identifies it. An empty file declares the tree without posting events. Each nonempty batch accepts at most 128 normalized events. Split larger exports at span boundaries. Each batch commits separately.

The importer hashes the canonical task tree, trace ID and ordered mapping. The first PUT pins that digest in PostgreSQL. A second PUT with a different trace or even a changed unseen span returns 409. Reordering the same plan has no effect. The digest detects configuration drift between cooperating importers. A trusted raw HTTP client can still send native events directly. The server cannot predict later attempts. Check the report's `attempts` for mapped spans that remain `UNSEEN`, even when `snapshot.complete` is true. Use one SDK trace per run.

Without a plan, `python3 -B tools/sdk_import.py examples/sdk.jsonl` infers one task per span at attempt 1. This mode requires a nonempty tree with all parents present. An omitted leaf is undetectable and `mappedCoverage` is null. For partial imports of that fixture, use [sdk-plan.json](../examples/sdk-plan.json) and a separate run.

## Read the journal and resolve conflicts

The CLI reads the SSE journal through the returned cursor. A start alone has sequence 1. It can later acquire an end. Agents and custom spans end at sequence 2. Every finished generation has a usage event at sequence 2 and a terminal event at sequence 3. These rules apply to this importer. Native workers may omit usage.

| Generation evidence | Usage event | Diagnostic tokens |
| --- | --- | --- |
| Positive sum of input and output tokens | `USAGE` | Sum |
| Both counts are zero | `USAGE_ZERO` | 0 |
| Usage is absent or null at the end | `USAGE_UNKNOWN` | null |
| No end received | None, shown as `UNOBSERVED` | null |

The wire count for unknown usage is zero. Interpret the event kind before the count. Reject malformed or negative counts upstream. The importer sends identifiers, event kinds, attempt and sequence numbers, and token sums. It discards prompts, responses, and error text.

Resend missing spans or the same normalized events after a lost reply. Event IDs use the span ID and sequence. A changed outcome, usage sum, usage kind, or task assignment for an existing event returns 409. The entire event batch rolls back. Stop retrying that batch. Preserve the original run and import the corrected export with a fresh `--run`. In the check, adding 7 tokens to the earlier failure yields 49 in the corrected copy.

## Compare the same evidence

Inspect `live` in the HTTP check output. Each successful step checks GET and replay equality. The baseline deduplicates the same journal by event ID, keeps the highest attempt per task, and sums all known usage. Both methods detect the missing leaf with the plan. Both report 0, 42, and 42 tokens across the partial, full, and repeated imports. Both identify the latest success and flag unknown usage. The baseline summary drops the earlier failure. The attempt report ties that failure to the unknown count. A separate rollback check includes a new parent before the conflicting correction and verifies that the journal stays unchanged.

To regenerate the retry export with `openai-agents==0.27.0`, run `python3 tools/capture_retry.py`. The script uses SDK serialization with no trace processors or model calls. Timestamps vary. The mapping and resulting events stay fixed.

The immutable receipt is a normalized event. A change from 31 input plus 11 output tokens to 30 plus 12 leaves the same total and is indistinguishable. The source digest covers the plan, not raw span contents. Do not use these totals for itemized billing.

## Run the SDK without a provider

With `openai-agents==0.27.0` installed, run `python3 -B tools/runner_check.py`. This uses `Runner.run_sync`, a deterministic local model with generation tracing, and a local processor. It blocks socket connections during the run. No API key is needed. The SDK allocates fresh IDs for four spans, in order from the root task through the agent, turn and generation. Both task and turn are custom spans. Expect nine normalized events and seven synthetic tokens.

This check collects completed spans in memory and infers a tree afterwards. It reports `mappedCoverage=null` and `capture=UNVERIFIED`. A crash can lose the entire export. The example covers one non-streaming model call. Other span types, including tool and response spans, are unsupported.

To test local delivery, start AgentDesk and use a new queue. This mode enqueues the export as one batch, drains all due batches in the selected queue and checks the journal, snapshot and replay. Each invocation uses a fresh run ID by default.

```sh
python3 -B tools/runner_check.py --deliver --db .agentdesk/runner/queue.sqlite3
```
