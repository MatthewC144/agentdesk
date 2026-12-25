# Local operations

Open the application root in your browser. Select a run or type its exact ID. The list shows up to 50 IDs in lexical order. The console polls process metrics every five seconds. An EventSource reads the journal through 30-second SSE windows. Select Issues to find a failed attempt, missing receipt or unknown usage. Expand one row, choose Inspect events and filter by event kind. Trace positions indicate receipt order only. Pause fixes the journal view while the trace continues receiving events. Resume catches up. Filtering searches received history and displays the newest 100 matches. Export JSON downloads that displayed subset. Use Reconnect to replay after a gap. Service health holds process metrics, separate from the selected stream. Recovery drill shows a recording from 0.4. Each tab consumes one of the 32 process-local streaming slots. Closed clients may still occupy a slot until a failed write or timeout. Reopen the run after overload. Reload the entire page after a restore.

**Verify journal** checks the current journal and projection in a read-only transaction. The result includes the checked cursor. Use the [restore procedure](restore.md) for historical completeness. The badges in Recent integrity scans refer to the most recent background check of each listed run. The scanner defaults to off. See [audit](audit.md).

The console only reads data. The underlying local API also accepts writes without authentication. Keep it on trusted loopback. Do not expose the app, Grafana or Prometheus publicly.

## Inspect without a monitoring stack

~~~sh
curl -fsS http://127.0.0.1:8717/ops/overview
curl -fsS http://127.0.0.1:8717/ops/audit
curl -fsS http://127.0.0.1:8717/actuator/prometheus
./agentdesk outbox metrics
~~~

The last command reads the selected local Python queue. Pass `--db PATH` before `metrics` for a different queue. Queue counts, retrying batches and oldest pending age are separate from JVM metrics. The JVM never opens arbitrary SQLite paths.

Micrometer exports HTTP histograms, JVM memory, GC, connection pool statistics, admission outcomes, lock timeouts, SSE slots and frames flushed by the server, and background check outcomes. Admission includes requests that later roll back or deduplicate. Flushed frames do not prove client consumption. A long-lived SSE request includes time spent waiting for events. Use the append route for write latency. No event IDs, run IDs or prompts are metric labels.

## Optional dashboards on Docker Desktop

Keep the app running on the host. Use the same AD_PORT in this terminal. The optional stack assumes host.docker.internal can reach the loopback app. Native Linux configurations without this bridge can use the raw endpoint or a local Prometheus. Keep the API on loopback.

~~~sh
export AD_GRAFANA_PASSWORD=$(openssl rand -hex 24)
docker compose -p agentdesk-observe -f monitoring/compose.yaml up -d
python3 -B tools/monitor_check.py
~~~

Open [Grafana](http://127.0.0.1:13040/d/ad-local) as admin with the generated password. Keep the password private. The [Prometheus targets](http://127.0.0.1:19090/targets) should show AgentDesk up. The checker verifies provisioning and all eight query expressions. A panel may be empty until the corresponding traffic occurs. Keep the same password for the lifetime of the stack. The dashboard uses five-second scrapes and one-minute rate windows. Stop this optional stack independently.

~~~sh
docker compose -p agentdesk-observe -f monitoring/compose.yaml stop
~~~

## Browser verification

Use a disposable service. Install Playwright for Python and Chromium in a separate environment if needed. Run `python3 -B tools/console_check.py` from the repo. It creates a synthetic run, streams updates, checks the verification button and tests missing and valid ID transitions at two widths. It writes local screenshots. Run `python3 -B tools/console_preview.py` to rebuild the offline HTML from the bundled sample and `python3 -B tools/console_ux_check.py` for the offline and live interaction tests. The 32-client saturation test requires a separate idle instance with no open console tabs.

## Check an expected retry

Run `./agentdesk walkthrough` and open the printed link. The console checks the SHA-256 of the bundled canonical demo plan against the run declaration. For your own fixed SDK plan, export canonical bytes once in a private directory, then choose **Load local plan**. The browser hashes the file locally without posting it. Keep raw span exports away from the console. Inferred plans cannot establish independent coverage.

~~~sh
./agentdesk walkthrough --export examples/retry-plan.json --output .agentdesk/retry.canonical.json
~~~

A native run or an unmatched plan shows unknown coverage. When stream and snapshot cursors agree, the mapped count checks expected event IDs, kinds and sequence positions for each planned span. It does not read the local SQLite capture marker or confirm a backup. Select an attempt for its sequence history. The attempt index includes events older than the 100 displayed rows. Earlier responses, including HTTP errors for an old selection or request, cannot overwrite a newer snapshot. Reload after a database restore even if the run ID stayed the same.
