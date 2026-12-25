# AgentDesk 0.4 recovery and write measurements

Six events in a restored database formed a valid journal. A separate receipt seal contained eight. The [recovery replay](../evidence/recovery.html) shows why a passing integrity check alone cannot authorize a cutover. The repair used the original events and retained the unknown usage flag. Consumers had to deduplicate by run and event ID after starting over.

## One host with two write targets

The [matrix](matrix.md) reverses trial order between cycles and excludes warmup. Each trial submits 300 events. Values are medians across five measured trials, with minimum and maximum in parentheses.

| Workload | Successful writes per second | Request p95 in ms |
| --- | ---: | ---: |
| One run, one target | 598.07 (560.03–713.07) | 9.68 (7.16–10.10) |
| One run, two targets | 565.72 (492.99–617.80) | 10.51 (8.38–11.05) |
| 100 runs, one target | 2041.01 (1199.46–2164.84) | 52.20 (48.80–89.08) |
| 100 runs, two targets | 2062.86 (1617.15–2549.25) | 54.14 (40.70–83.78) |
| One run with scraping | 601.96 (518.97–676.39) | 9.12 (7.65–12.05) |
| Scan disabled | 512.88 (496.67–621.80) | 10.77 (8.73–11.29) |
| Scan enabled | 586.28 (539.82–610.51) | 9.44 (8.37–9.63) |

The ranges overlap. A second JVM still contends for the same run lock. These measurements do not establish a scaling benefit or a general latency guarantee.

[Raw trials](../evidence/matrix.jsonl) · [Endurance log](../evidence/endurance.jsonl) · [Audit takeover](../evidence/audit.jsonl) · [Migration and recovery](restore.md)
