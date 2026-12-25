# Inspect a retry in AgentDesk 0.5.1

Open the [offline preview](../evidence/AgentDesk-Preview.html) from a local checkout. **Sample data** and **Recorded check** indicate a recording. The file never contacts the service.

1. In **research-pipeline-07**, select **1 earlier failure**. Compare retrieval attempt 1 with attempt 2 under **All attempts**.
2. Choose **Inspect events**. **Failures** shows cursor 5. **All usage** reveals `USAGE_UNKNOWN` at cursor 4. The total of 2,848 excludes unreported usage.
3. Select **Export JSON** to save up to 100 displayed matches. **Clear filters** restores the list.
4. Compare **support-retry-02** and **support-retry-03**. Both have complete observed sequences. Mapped coverage changes from 2/3 to 3/3. Without a plan the console displays **Unknown**.
5. In **Recovery drill**, switch between backups. Missing events fall from two to zero. This view reads a recording and leaves PostgreSQL untouched.

## Read the trace

Each row represents one attempt. Dots mark receipts and bars connect their first and last cursors. Width measures receipt order. It cannot tell you how long execution took or which tasks ran concurrently. Press `/` to search and Escape to close the navigation drawer. Use Tab and Enter to navigate.

[Desktop](../evidence/ui/overview-1360.png) · [Mobile](../evidence/ui/overview-390.png) · [Service health](../evidence/ui/service.png) · [Recovery](../evidence/ui/recovery.png)

## Inspect a live run

Follow the [quick start](../README.md#quick-start), run `./agentdesk walkthrough`, and open the printed URL. Search matches the first 50 IDs. Enter an exact ID to open another run.

| Symptom | Action |
| --- | --- |
| Lookup failed | Check the ID and access. The console clears the previous result. |
| The trace advances while the journal stays still | Select **Resume**. **Pause** freezes only the journal. |
| Stream gap | Select **Reconnect** to resume from the last trusted cursor. A successful database check cannot repair a broken connection. |
| Verification timed out | Repeat the read-only check. The previous outcome remains unknown. |
| An older event is missing from the table | Filter by attempt. The browser retains received history and renders up to 100 recent matches. |

The [recorded browser checks](../evidence/ui/test-results.txt) cover Chromium widths from 320 to 1360 pixels, keyboard focus, exports, delayed responses, denied requests, timeouts, and reconnection. They do not cover physical phones, screen readers, Safari, Firefox, or user studies.
