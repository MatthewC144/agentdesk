# Check SDK delivery after a crash

Use Python 3.10 or later on Linux or macOS. Run the checks from the project root. The script uses the [retry fixture](../examples/retry.jsonl) and temporary SQLite files. It needs permission to bind random ports on `127.0.0.1`. It makes no model calls.

## Check the sender without AgentDesk

```sh
python3 -B tools/delivery_check.py --offline
```

Look for two `PASS` lines. The first check kills a child with `SIGKILL` after SQLite commits. The parent opens the same queue and tries a port with no listener. The batch must remain pending.

The second check uses a local HTTP server. A 429 sets a 15-second `Retry-After`. Seven 503 responses exhaust the eight attempts. The check advances the sender clock to each due time and tests that an immediate second drain sends nothing. It checks the delay bounds and requeues the dead batch by ID.

The check also searches the temporary files and queue diagnostics for a marker placed in synthetic input, output, model configuration, span errors and HTTP error bodies. This checks those fields only. Keep sensitive data out of identifiers.

## Check the sender against PostgreSQL

Start AgentDesk with a disposable database. The full check creates five random run IDs, replays those runs and leaves them in PostgreSQL. It removes the temporary local queues when it exits.

```sh
AD_PORT=8717 python3 -B tools/delivery_check.py
```

Set `AD_PORT` to the running server's port. The full check includes the offline cases. It delivers both recovered batches and tests three more failures.

- A child receives HTTP 200 for its POST. A test hook sends `SIGKILL` before SQLite deletes the batch. The next sender must finish delivery.
- A loopback proxy receives the committed POST response and closes the connection before forwarding it. The sender must retry the same POST bytes.
- A second queue changes the known usage to 43 under an existing event ID. The server must return 409. The sender must quarantine that batch immediately and deliver an independent run in the same drain.

Check for a zero exit status and the final `PASS` line. Each run must contain exactly eight SSE events at cursors 1 through 8. The check compares every event with the frozen mapping and compares GET before and after replay. Attempt 1 failed with unknown usage. Attempt 2 succeeded with 42 observed tokens. The run must remain complete with `hasUnknownUsage=true`.

These checks read the journal through HTTP. They cover process death and lost responses. They do not simulate disk failure or verify external tool side effects.
